import AVFoundation
import Darwin
import Foundation
import Speech

private let maximumRecordingMs: Int64 = 10 * 60 * 1_000

private struct Command: Decodable {
  let type: String
  let locale: String?
}

private struct Event: Encodable {
  let type: String
  let status: String?
  let locale: String?
  let elapsedMs: Int64?
  let code: String?
  let message: String?
  let text: String?
  let durationMs: Int64?
  let microphone: String?
  let speech: String?

  init(type: String, status: String? = nil, locale: String? = nil,
       elapsedMs: Int64? = nil, code: String? = nil, message: String? = nil,
       text: String? = nil, durationMs: Int64? = nil,
       microphone: String? = nil, speech: String? = nil) {
    self.type = type
    self.status = status
    self.locale = locale
    self.elapsedMs = elapsedMs
    self.code = code
    self.message = message
    self.text = text
    self.durationMs = durationMs
    self.microphone = microphone
    self.speech = speech
  }
}

private final class SpeechSocket {
  let handle: FileHandle

  init(path: String) throws {
    let bytes = Array(path.utf8) + [0]
    guard bytes.count <= MemoryLayout.size(ofValue: sockaddr_un().sun_path) else {
      throw POSIXError(.ENAMETOOLONG)
    }
    let descriptor = socket(AF_UNIX, SOCK_STREAM, 0)
    guard descriptor >= 0 else { throw POSIXError(.EIO) }
    var address = sockaddr_un()
    address.sun_len = UInt8(MemoryLayout<sockaddr_un>.size)
    address.sun_family = sa_family_t(AF_UNIX)
    withUnsafeMutableBytes(of: &address.sun_path) { destination in
      bytes.withUnsafeBytes { source in destination.copyMemory(from: source) }
    }
    let result = withUnsafePointer(to: &address) {
      $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
        connect(descriptor, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
      }
    }
    guard result == 0 else {
      Darwin.close(descriptor)
      throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
    }
    handle = FileHandle(fileDescriptor: descriptor, closeOnDealloc: true)
  }

  func close() {
    try? handle.close()
  }
}

private func readLine(from handle: FileHandle) -> String? {
  var bytes: [UInt8] = []
  while bytes.count <= 1_000_000 {
    let chunk = handle.readData(ofLength: 1)
    guard let byte = chunk.first else {
      return bytes.isEmpty ? nil : String(decoding: bytes, as: UTF8.self)
    }
    if byte == 10 { return String(decoding: bytes, as: UTF8.self) }
    bytes.append(byte)
  }
  return ""
}

@MainActor
private final class SpeechHelper {
  private let engine = AVAudioEngine()
  private var socket: SpeechSocket?
  private var output: FileHandle = .standardOutput
  private var locale = "zh-CN"
  private var recognizer: SFSpeechRecognizer?
  private var recognitionTask: SFSpeechRecognitionTask?
  private var audioFile: AVAudioFile?
  private var audioURL: URL?
  private var startedAt: Date?
  private var isRecording = false
  private var isTranscribing = false
  private var durationMs: Int64 = 0
  private var progressTask: Task<Void, Never>?
  private var limitTask: Task<Void, Never>?
  private var shutdownContinuation: CheckedContinuation<Void, Never>?
  private var stopping = false

  func run() async {
    let arguments = CommandLine.arguments
    if let index = arguments.firstIndex(of: "--socket"), index + 1 < arguments.count {
      do {
        socket = try SpeechSocket(path: arguments[index + 1])
        output = socket!.handle
      } catch {
        FileHandle.standardError.write(Data("Unable to connect to Astra Desktop: \(error.localizedDescription)\n".utf8))
        exit(1)
      }
    }
    emit(Event(type: "ready"))
    var reader: Task<Void, Never>?
    await withCheckedContinuation { continuation in
      shutdownContinuation = continuation
      let input = socket?.handle ?? FileHandle.standardInput
      reader = Task.detached {
        while let line = readLine(from: input) {
          guard let data = line.data(using: .utf8),
                let command = try? JSONDecoder().decode(Command.self, from: data) else { continue }
          await self.handle(command)
        }
        await self.cancel()
      }
    }
    reader?.cancel()
    socket?.close()
  }

  private func emit(_ event: Event) {
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys]
    guard let data = try? encoder.encode(event),
          let line = String(data: data, encoding: .utf8) else { return }
    output.write(Data((line + "\n").utf8))
  }

  func cancel() async {
    guard !stopping else { return }
    stopping = true
    progressTask?.cancel()
    limitTask?.cancel()
    recognitionTask?.cancel()
    recognitionTask = nil
    stopEngine()
    removeAudio()
    audioFile = nil
    recognizer = nil
    emit(Event(type: "cancelled", locale: locale))
    shutdown()
  }

  func dispose() async {
    await cancel()
  }

  private func handle(_ command: Command) async {
    switch command.type {
    case "start":
      guard !isRecording, !isTranscribing, !stopping else {
        emit(Event(type: "error", code: "audio_failed", message: "A recording is already active."))
        return
      }
      stopping = false
      locale = command.locale == "en-US" ? "en-US" : "zh-CN"
      do {
        try await start(locale: locale)
      } catch let failure as SpeechFailure {
        fail(failure)
      } catch {
        fail(SpeechFailure(code: "audio_failed", message: error.localizedDescription))
      }
    case "permissions", "requestPermissions":
      if command.type == "requestPermissions" {
        do {
          try await requestPermissions()
        } catch {
          emitPermissionState()
          shutdown()
          return
        }
      }
      emitPermissionState()
      shutdown()
    case "stop":
      guard isRecording else {
        emit(Event(type: "error", code: "audio_failed", message: "No recording is active."))
        return
      }
      stopRecording()
    case "cancel", "dispose":
      if command.type == "dispose" {
        await dispose()
      } else {
        await cancel()
      }
    default:
      break
    }
  }

  private func requestPermissions() async throws {
    let microphoneGranted = await AVCaptureDevice.requestAccess(for: .audio)
    guard microphoneGranted else {
      throw SpeechFailure(code: "microphone_denied", message: "Microphone access is denied. Allow it in System Settings > Privacy & Security > Microphone.")
    }
    let speechGranted = await withCheckedContinuation { continuation in
      SFSpeechRecognizer.requestAuthorization { status in
        continuation.resume(returning: status == .authorized)
      }
    }
    guard speechGranted else {
      throw SpeechFailure(code: "speech_denied", message: "Speech recognition access is denied. Allow it in System Settings > Privacy & Security > Speech Recognition.")
    }
  }

  private func emitPermissionState() {
    emit(Event(type: "permissions", microphone: microphonePermissionStatus(), speech: speechPermissionStatus()))
  }

  private func microphonePermissionStatus() -> String {
    switch AVCaptureDevice.authorizationStatus(for: .audio) {
    case .authorized: return "granted"
    case .denied: return "denied"
    case .restricted: return "restricted"
    case .notDetermined: return "notDetermined"
    @unknown default: return "unknown"
    }
  }

  private func speechPermissionStatus() -> String {
    switch SFSpeechRecognizer.authorizationStatus() {
    case .authorized: return "granted"
    case .denied: return "denied"
    case .restricted: return "restricted"
    case .notDetermined: return "notDetermined"
    @unknown default: return "unknown"
    }
  }

  private func start(locale requestedLocale: String) async throws {
    emit(Event(type: "state", status: "requesting", locale: locale, elapsedMs: 0))
    try await requestPermissions()
    guard let speechRecognizer = SFSpeechRecognizer(locale: Locale(identifier: requestedLocale)) else {
      throw SpeechFailure(code: "recognizer_unavailable", message: "Speech recognition is unavailable for this language.")
    }
    guard speechRecognizer.isAvailable else {
      throw SpeechFailure(code: "recognizer_unavailable", message: "Speech recognition is currently unavailable.")
    }
    if #available(macOS 13.0, *) {
      guard speechRecognizer.supportsOnDeviceRecognition else {
        throw SpeechFailure(code: "offline_unavailable", message: "On-device speech recognition is unavailable for this language. No audio was sent to a cloud service.")
      }
    }
    recognizer = speechRecognizer

    let directory = FileManager.default.temporaryDirectory
      .appendingPathComponent("astra-speech-\(UUID().uuidString)", isDirectory: true)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true,
                                            attributes: [.posixPermissions: 0o700])
    let url = directory.appendingPathComponent("recording.wav")
    audioURL = url
    do {
      let input = engine.inputNode
      let format = input.outputFormat(forBus: 0)
      guard format.sampleRate > 0, format.channelCount > 0 else {
        throw SpeechFailure(code: "audio_failed", message: "No usable microphone input is available.")
      }
      audioFile = try AVAudioFile(forWriting: url, settings: format.settings)
      input.installTap(onBus: 0, bufferSize: 4_096, format: format) { [weak self] buffer, _ in
        // AVAudioFile is thread-safe; the callback never waits on the main actor.
        try? self?.audioFile?.write(from: buffer)
      }
      engine.prepare()
      try engine.start()
    } catch {
      removeAudio()
      throw SpeechFailure(code: "audio_failed", message: "Unable to start microphone recording: \(error.localizedDescription)")
    }
    isRecording = true
    startedAt = Date()
    emit(Event(type: "recording", status: "recording", locale: locale, elapsedMs: 0))
    progressTask = Task { [weak self] in
      while !Task.isCancelled {
        try? await Task.sleep(nanoseconds: 250_000_000)
        guard let self, self.isRecording, let started = self.startedAt else { return }
        self.emitProgress(started)
      }
    }
    limitTask = Task { [weak self] in
      try? await Task.sleep(nanoseconds: UInt64(maximumRecordingMs) * 1_000_000)
      guard let self, self.isRecording, !Task.isCancelled else { return }
      self.stopRecording()
      self.fail(SpeechFailure(code: "timeout", message: "The maximum recording time of 10 minutes was reached."))
    }
  }

  private func stopRecording() {
    guard isRecording else { return }
    isRecording = false
    durationMs = startedAt.map { Int64(Date().timeIntervalSince($0) * 1_000) } ?? 0
    stopEngine()
    guard let url = audioURL else {
      fail(SpeechFailure(code: "audio_failed", message: "The recording file is missing."))
      return
    }
    isTranscribing = true
    emit(Event(type: "state", status: "transcribing", locale: locale, elapsedMs: durationMs))
    guard let recognizer else {
      fail(SpeechFailure(code: "recognizer_unavailable", message: "Speech recognition is unavailable."))
      return
    }
    let request = SFSpeechURLRecognitionRequest(url: url)
    request.shouldReportPartialResults = false
    request.taskHint = .dictation
    if #available(macOS 13.0, *) {
      request.requiresOnDeviceRecognition = true
    }
    recognitionTask = recognizer.recognitionTask(with: request) { [weak self] result, error in
      Task { @MainActor in
        guard let self else { return }
        if let result, result.isFinal {
          let text = result.bestTranscription.formattedString.trimmingCharacters(in: .whitespacesAndNewlines)
          self.recognitionTask = nil
          if text.isEmpty {
            self.fail(SpeechFailure(code: "empty_transcript", message: "No speech was recognized."))
          } else {
            self.emit(Event(type: "result", text: text, durationMs: self.durationMs))
            self.removeAudio()
            self.recognizer = nil
            self.shutdown()
          }
        } else if let error {
          self.recognitionTask = nil
          self.fail(SpeechFailure(code: normalize(error), message: error.localizedDescription))
        }
      }
    }
  }

  private func stopEngine() {
    if engine.isRunning { engine.stop() }
    engine.inputNode.removeTap(onBus: 0)
    if #available(macOS 15.0, *) {
      if let file = audioFile { file.close() }
    }
    audioFile = nil
  }

  private func emitProgress(_ started: Date) {
    let elapsed = min(maximumRecordingMs, Int64(Date().timeIntervalSince(started) * 1_000))
    emit(Event(type: "state", status: "recording", locale: locale, elapsedMs: elapsed))
  }

  private func fail(_ failure: SpeechFailure) {
    guard !stopping else { return }
    stopping = true
    progressTask?.cancel()
    limitTask?.cancel()
    recognitionTask?.cancel()
    recognitionTask = nil
    isRecording = false
    isTranscribing = false
    stopEngine()
    removeAudio()
    recognizer = nil
    emit(Event(type: "error", status: "error", locale: locale,
               elapsedMs: durationMs, code: failure.code, message: failure.message))
    shutdown()
  }

  private func removeAudio() {
    if let audioURL { try? FileManager.default.removeItem(at: audioURL.deletingLastPathComponent()) }
    audioURL = nil
  }

  private func shutdown() {
    shutdownContinuation?.resume()
    shutdownContinuation = nil
  }
}

private struct SpeechFailure: Error {
  let code: String
  let message: String
}

private func normalize(_ error: Error) -> String {
  let nsError = error as NSError
  if nsError.domain == "NSPOSIXErrorDomain" && nsError.code == Int(ENOSPC) { return "audio_failed" }
  if nsError.localizedDescription.localizedCaseInsensitiveContains("siri and dictation") ||
      nsError.localizedDescription.localizedCaseInsensitiveContains("dictation is disabled") { return "dictation_disabled" }
  if nsError.localizedDescription.localizedCaseInsensitiveContains("on-device") ||
      nsError.localizedDescription.localizedCaseInsensitiveContains("on device") { return "offline_unavailable" }
  return "recognizer_unavailable"
}

private let helper = SpeechHelper()
let termination = DispatchSource.makeSignalSource(signal: SIGTERM, queue: .main)
signal(SIGTERM, SIG_IGN)
termination.setEventHandler {
  Task { @MainActor in await helper.cancel() }
}
termination.resume()
let interruption = DispatchSource.makeSignalSource(signal: SIGINT, queue: .main)
signal(SIGINT, SIG_IGN)
interruption.setEventHandler {
  Task { @MainActor in await helper.cancel() }
}
interruption.resume()
await helper.run()
