// Exercise the shipped binary and actual xterm reflow, not a widget rectangle
// or a text parser that cannot move existing rows on terminal resize.
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const readline = require('node:readline');
const { Terminal } = require('@xterm/headless');

const binary = path.resolve(process.env.ASTRA_TEST_BINARY || '../../target/debug/astra');
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

async function journey(sizes, { draft = false, rapid = false, displacedCursor = false,
  historyRows = 0, drag = false, missingReply = false, commitHistory = false,
  postResizeCommit = false, gracefulExit = false } = {}) {
  const checkTranscriptReturn = draft && sizes.length === 0 && !rapid;
  const checkContextReturn = !draft && sizes.length === 0 && !rapid && !commitHistory;
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'astra-reflow-'));
  const terminal = new Terminal({ cols: 100, rows: 30, scrollback: 2000, allowProposedApi: true });
  const child = spawn('python3', ['-u', path.join(__dirname, 'pty_bridge.py'), binary, root, String(historyRows)], {
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const exited = once(child, 'exit');
  const trace = [];
  const started = Date.now();
  let tracingResize = false;
  let cursorReports = 0;
  let dropCursorReplies = false;
  const send = message => {
    if (tracingResize) snapshot('send ' + JSON.stringify(message));
    child.stdin.write(JSON.stringify(message) + '\n');
  };
  terminal.onData(input => {
    if (/\x1b\[\d+;\d+R/.test(input)) {
      cursorReports++;
      if (dropCursorReplies) return;
    }
    if (tracingResize) snapshot('reply ' + JSON.stringify(input));
    send({ input });
  });
  let writes = Promise.resolve();
  let pendingResize = null;
  let lastOutput = Date.now();
  const output = [];
  readline.createInterface({ input: child.stdout }).on('line', line => {
    const message = JSON.parse(line);
    if (message.resize) {
      const applyResize = pendingResize;
      writes = writes.then(() => {
        // A timed-out request has already failed; its late ACK must not
        // replace that failure or interfere with cleanup/a later request.
        if (applyResize && pendingResize === applyResize) return applyResize(message.resize);
      });
      return;
    }
    const data = Buffer.from(message.data, 'base64');
    output.push(data);
    lastOutput = Date.now();
    writes = writes.then(() => new Promise(resolve => terminal.write(data, resolve))).then(() => {
      if (tracingResize) snapshot('output');
    });
  });
  const lines = (buffer = terminal.buffer.active) =>
    Array.from({ length: buffer.length }, (_, i) => buffer.getLine(i).translateToString(true));
  function snapshot(label) {
    const b = terminal.buffer.active;
    trace.push({label, elapsedMs: Date.now() - started, size: [terminal.cols, terminal.rows], base: b.baseY,
      cursor: [b.cursorX, b.cursorY],
      ui: lines().map((v, row) => ({row, v})).filter(x => /DRAFT_SENTINEL|Message Astra|resize-model.*Ask/.test(x.v))});
  }
  async function resize(cols, rows, displaceCursor = false) {
    assert.equal(pendingResize, null, 'only one PTY resize may be outstanding');
    let timer;
    try {
      await new Promise((resolve, reject) => {
        timer = setTimeout(() => reject(new Error('PTY resize was not acknowledged')), 15000);
        pendingResize = async size => {
          try {
            assert.deepEqual(size, [cols, rows]);
            // Apply geometry in the same ordered stream as output. A DSR
            // must not observe the new emulator size before TIOCSWINSZ, or
            // an old output chunk after geometry from a later command.
            terminal.resize(cols, rows);
            if (displaceCursor) {
              await new Promise(done => terminal.write('\x1b[2B', done));
            }
            resolve();
          } catch (error) { reject(error); }
        };
        send({ resize: [cols, rows] });
      });
    } finally {
      clearTimeout(timer);
      pendingResize = null;
    }
  }
  async function waitFor(predicate) {
    const deadline = Date.now() + 15000;
    while (Date.now() < deadline) {
      await delay(30);
      await writes;
      if (predicate()) return;
      if (child.exitCode !== null) break;
    }
    throw new Error('UI did not settle:\n' + lines().join('\n'));
  }
  async function settle() {
    await delay(200);
    await waitFor(() => Date.now() - lastOutput >= 200);
  }
  const expectedNormalHistory = [];
  const visibleLines = (buffer = terminal.buffer.active) =>
    lines(buffer).slice(buffer.baseY, buffer.baseY + terminal.rows);
  async function submitAndCheck(command, expected, label) {
    send({ input: '\x1b[200~' + command + '\x1b[201~\r' });
    await waitFor(() => terminal.buffer.active.type === 'alternate' &&
      visibleLines(terminal.buffer.alternate).some(line => line.includes(expected)) &&
      lines(terminal.buffer.normal).some(line => line.includes(expected)));
    await settle();
    assert(visibleLines(terminal.buffer.alternate).some(line => line.includes(expected)),
      'committed output is not visible in the alternate screen: ' + label);
    expectedNormalHistory.push(expected);
    check(label);
  }
  function liveDraft() {
    const buffer = terminal.buffer.active;
    const screen = lines().slice(buffer.baseY);
    const top = screen.slice(0, buffer.cursorY + 1).findLastIndex(line => line.startsWith('╭'));
    const bottom = screen.findIndex((line, row) => row > buffer.cursorY && line.startsWith('╰'));
    if (top < 0 || bottom < 0 || !screen[buffer.cursorY]?.startsWith('│')) return '';
    return screen.slice(top + 1, bottom).map(line => line.slice(1, -1)).join('').replace(/[\s›▏]/g, '');
  }
  function checkHistory(label) {
    const normal = lines(terminal.buffer.normal);
    const alternate = lines(terminal.buffer.alternate);
    const context = label + '\n--- normal ---\n' + normal.join('\n') +
      '\n--- alternate ---\n' + alternate.join('\n');
    const flattened = normal.join('').replace(/\s/g, '');
    assert.equal(normal.filter(line => line.includes('RESIZE_HISTORY_SENTINEL')).length, 1,
      'pre-existing normal-screen history was lost or duplicated: ' + context);
    const history = flattened.match(/RESIZE_HISTORY_SENTINEL((?:history)+)/);
    assert.equal(history?.[1], 'history'.repeat(20), 'history text was damaged: ' + context);
    for (let row = 0; row < historyRows; row++) {
      assert(flattened.includes('REFLOW-' + String(row).padStart(2, '0') + 'wide-line'.repeat(21)),
        'wrapped history was lost or damaged: ' + context);
    }
    assert.equal(normal.filter(line => line.includes('Workspace trusted')).length, 1,
      'committed startup history was lost or duplicated: ' + context);
    assert(!Buffer.concat(output).includes(Buffer.from('\x1b[3J')), 'resize purged native scrollback');
  }
  function check(label) {
    const all = lines();
    const visible = all.slice(terminal.buffer.active.baseY, terminal.buffer.active.baseY + terminal.rows);
    const footers = all.filter(line => line.includes('resize-model') && line.includes('Ask'));
    const prompts = all.filter(line => line.includes(draft ? 'DRAFT_SENTINEL' : 'Message Astra'));
    const context = label + '\n' + all.join('\n');
    assert.equal(footers.length, 1, 'footer leaked into screen/scrollback: ' + context);
    assert.equal(prompts.length, 1, 'composer missing or duplicated: ' + context);
    assert(visible.some(line => line.includes(draft ? 'DRAFT_SENTINEL' : 'Message Astra')), 'live composer not visible: ' + context);
    if (drag || missingReply) {
      assert.equal(visible.filter(line => line.startsWith('╭')).length, 1,
        'live composer border missing or duplicated: ' + context);
      assert.equal(all.filter(line => line.startsWith('╭')).length, 1,
        'composer border leaked into native scrollback: ' + context);
      if (terminal.buffer.active.type === 'alternate') {
        const normal = lines(terminal.buffer.normal);
        assert(!normal.some(line => line.startsWith('╭') || line.includes('Message Astra') ||
          (line.includes('resize-model') && line.includes('Ask'))),
        'transient composer entered the normal buffer: ' + normal.join('\n'));
      }
    }
    const tips = all.filter(line => line.includes('· Tip'));
    assert(!all.some(line => line.startsWith('  Ctrl+G agents · Ctrl+O transcript')),
      'permanent shortcut row appeared in the viewport or scrollback: ' + context);
    if (terminal.cols >= 80 && terminal.rows >= 15) {
      const edge = '─'.repeat(terminal.cols - 2);
      const frameStart = visible.indexOf('╭' + edge + '╮');
      const frameEnd = visible.indexOf('╰' + edge + '╯');
      assert(frameStart >= 0 && frameEnd > frameStart + 1,
        'composer frame does not reach both terminal edges: ' + context);
      assert.equal(visible.indexOf(footers[0]), frameEnd + 1,
        'workspace status must sit directly below the input frame: ' + context);
      assert(visible.slice(frameStart + 1, frameEnd).every(line => line.startsWith('│') && line.endsWith('│')),
        'composer side border was displaced: ' + context);
    }
    assert.equal(tips.length, visible.filter(line => line.includes('· Tip')).length,
      'a tip leaked into scrollback: ' + context);
    if (draft) assert.equal(tips.length, 0, 'tips should yield to a draft: ' + context);
    else if (terminal.cols >= 80) {
      assert.equal(tips.length, 1, 'the live composer should show a tip: ' + context);
      assert(tips[0].includes('Message Astra'), 'the tip left its input row: ' + context);
    }
    checkHistory(label);
    console.log('PASS', label);
  }
  let testError;
  try {
    await waitFor(() => lines().some(line => /trust|Trust/.test(line)) ||
      lines().some(line => line.includes('Message Astra')));
    if (!lines().some(line => line.includes('Message Astra'))) send({ input: '\r' });
    await waitFor(() => lines().some(line => line.includes('Message Astra')));
    await settle();
    if (draft) {
      send({ input: '\x1b[200~DRAFT_SENTINEL ' + 'draft '.repeat(20) + '\x1b[201~' });
      await waitFor(() => lines().some(line => line.includes('DRAFT_SENTINEL')));
      await settle();
    }
    check('initial 100x30');
    if (commitHistory) {
      await submitAndCheck('/explain', 'Explain on', 'committed history visible at 100x30');
      for (const cols of [40, 30]) {
        await resize(cols, 24);
        await settle();
        const text = visibleLines().join(' ').replace(/\s+/g, ' ');
        assert(text.includes('Result · Explain on · report after each turn (html)'),
          'narrow preview clipped the committed result: ' + text);
        console.log('PASS', `wrapped committed history at ${cols}x24`);
      }
      await resize(73, 32);
      await settle();
      check('committed history resize to 73x32');
      await submitAndCheck('/explain off', 'Explain off', 'committed history after resize');

      send({ input: '\x0f' });
      await waitFor(() => lines().some(line => line.includes('· Transcript')) &&
        lines().some(line => line.includes('Explain on')) &&
        lines().some(line => line.includes('Explain off')));
      send({ input: '\x0f' });
      await waitFor(() => visibleLines().some(line => line.includes('Message Astra')) &&
        visibleLines().some(line => line.includes('Explain off')));
      await settle();
      check('transcript returns to compact committed history');
      for (const rows of [12, 10, 8, 7, 6]) {
        await resize(100, rows);
        await settle();
        const visible = visibleLines();
        assert(visible.some(line => line.includes('Explain off')),
          'latest committed result is hidden at 100x' + rows + ':\n' + visible.join('\n'));
        assert(visible.some(line => line.includes('Message Astra')),
          'composer is hidden at 100x' + rows);
        console.log('PASS', `latest committed history at 100x${rows}`);
      }
      return;
    }
    if (missingReply) {
      dropCursorReplies = true;
      await resize(68, 28);
      await delay(700);
      await settle();
      check('single resize with missing cursor reply');
      send({ input: '\x0c' });
      await settle();
      check('missing cursor reply after Ctrl+L');
      if (postResizeCommit) {
        await submitAndCheck('/explain', 'Explain on', 'committed history after missing CPR');
      }
      return;
    }
    if (checkTranscriptReturn) {
      const draftText = 'DRAFT_SENTINEL';
      const inline = terminal.buffer.active;
      const originalDraftRow = lines().slice(inline.baseY).findIndex(line => line.includes(draftText));
      const originalCursor = inline.cursorY;
      send({ input: '\x0f' });
      await waitFor(() => lines().some(line => line.includes('· Transcript')));
      send({ input: '\x0f' });
      await waitFor(() => lines().some(line => line.includes(draftText)));
      await settle();
      const buffer = terminal.buffer.active;
      const draftRow = lines().slice(buffer.baseY).findIndex(line => line.includes(draftText));
      assert.equal(draftRow, originalDraftRow,
        'returning from the transcript moved the draft: ' + lines().join('\n'));
      assert.equal(buffer.cursorY, originalCursor, 'returning from the transcript moved the cursor');
      const cursor = buffer.cursorY;
      send({ input: '\x1b[200~跟进 patch.rs\x1b[201~' });
      await waitFor(() => lines().some(line => line.includes('跟进 patch.rs')));
      await settle();
      assert.equal(buffer.cursorY, cursor, 'typing on the current line moved the input cursor');
      check('typing after a transcript round trip');
    }
    if (checkContextReturn) {
      const visible = () => lines().slice(terminal.buffer.active.baseY);
      const normal = () => lines(terminal.buffer.normal);
      assert(normal().some(line => line.includes('RESIZE_HISTORY_SENTINEL')),
        'baseline normal-screen history was lost before opening the panel');
      const openContext = async () => {
        send({ input: '\x1b[200~/context\x1b[201~\r' });
        await waitFor(() => terminal.buffer.active.type === 'alternate' &&
          visible().some(line => line.startsWith('╭─ /context ')));
        await settle();
        const panel = visible();
        assert(panel.some(line => line.startsWith('╰─') && line.includes('Esc close')),
          'context panel lost its keyboard hints');
        assert(panel.some(line => line.includes('resize-model') && line.includes('Ask')),
          'context panel lost the model or permission mode');
      };
      const closeContext = async (label) => {
        send({ input: '\x1b' });
        await waitFor(() => terminal.buffer.active.type === 'alternate' &&
          !visible().some(line => line.startsWith('╭─ /context ')) &&
          visible().some(line => line.includes('Message Astra')));
        await settle();
        assert(normal().some(line => line.includes('RESIZE_HISTORY_SENTINEL')),
          'closing the panel lost normal-screen history');
        check(label);
      };
      await openContext();
      await closeContext('close /context without moving the conversation');
      await openContext();
      const reportsBeforeResize = cursorReports;
      await resize(42, 18);
      await settle();
      assert.equal(cursorReports, reportsBeforeResize, 'alternate resize asked for a cursor');
      await closeContext('close /context after resize');

      await openContext();
      const reportsBeforeLoss = cursorReports;
      dropCursorReplies = true;
      for (const [cols, rows] of [[76, 24], [39, 16], [55, 21]]) {
        await resize(cols, rows);
        await settle();
        assert.equal(terminal.buffer.active.type, 'alternate');
        assert.equal(cursorReports, reportsBeforeLoss);
      }
      send({ input: '\x1b' });
      await waitFor(() => terminal.buffer.active.type === 'alternate' &&
        visible().some(line => line.includes('Message Astra')));
      send({ input: '\x1b[200~DROPPED_REPLY_DRAFT\x1b[201~' });
      await waitFor(() => visible().some(line => line.includes('DROPPED_REPLY_DRAFT')));
      await settle();
      assert.equal(cursorReports, reportsBeforeLoss, 'compact resize issued a cursor query');
      assert(normal().some(line => line.includes('RESIZE_HISTORY_SENTINEL')),
        'panel/resize journey erased previous normal-screen history');
      await resize(65, 22);
      send({ input: '\x1b[200~_AFTER_SECOND_RESIZE\x1b[201~' });
      await waitFor(() => liveDraft() === 'DROPPED_REPLY_DRAFT_AFTER_SECOND_RESIZE');
      await settle();
      assert.equal(cursorReports, reportsBeforeLoss, 'second compact resize issued a cursor query');
      assert.equal(liveDraft(), 'DROPPED_REPLY_DRAFT_AFTER_SECOND_RESIZE');
      checkHistory('second resize after panel round trip');
      return;
    }
    tracingResize = rapid || drag;
    for (const [index, [cols, rows]] of sizes.entries()) {
      const reportsBeforeResize = cursorReports;
      const outputBeforeResize = output.length;
      // Apply the final cursor displacement before ACK-following output can
      // issue a query, rather than depending on the JavaScript continuation.
      await resize(cols, rows, displacedCursor && index === sizes.length - 1);
      if (rapid) snapshot('resize');
      if (drag) {
        // Match the issue's continuous drag without waiting for a full redraw
        // between geometry changes. Owned-screen resize must not request CPR.
        await delay(16);
        continue;
      }
      // Establish a real query in flight before racing subsequent resizes;
      // do not rely on the Rust process being scheduled within ten ms in CI.
      if (terminal.buffer.active.type === 'alternate') {
        assert.equal(cursorReports, reportsBeforeResize,
          'alternate-screen resize must not query the cursor');
      } else if (!rapid || index === 0) {
        await waitFor(() => cursorReports > reportsBeforeResize);
      }
      if (rapid) {
        await delay(10);
      } else {
        await settle();
        const label = `${cols}x${rows}`;
        const redraw = Buffer.concat(output.slice(outputBeforeResize)).toString();
        const screenClears = redraw.match(/\x1b\[J/g) ?? [];
        assert.equal(screenClears.length, 1, 'resize must clear the old viewport once: ' + label +
          '\nraw redraw: ' + JSON.stringify(redraw));
        if (historyRows > 0) {
          // An emulator can move old composer rows into native history before
          // replying. Assert the live input and committed output we can keep.
          assert.equal(liveDraft(), 'DRAFT_SENTINEL' + 'draft'.repeat(20), label);
          const visible = lines().slice(terminal.buffer.active.baseY);
          assert.equal(visible.filter(line => line.includes('DRAFT_SENTINEL')).length, 1, label);
          checkHistory(label);
          console.log('PASS', label, 'with wrapped history');
        } else {
          check(label);
        }
      }
    }
    if (rapid || drag) {
      await settle();
      const label = drag ? 'continuous drag without cursor queries' :
        displacedCursor ? 'rapid resize with cursor displacement' : 'rapid resize round trips';
      check(label);
      if (drag) {
        send({ input: '\x0c' });
        await settle();
        check('continuous drag after Ctrl+L');
      }
    }
  } catch (error) {
    testError = error;
    if (rapid || drag) console.error(JSON.stringify(trace, null, 2));
    throw error;
  } finally {
    if (child.exitCode === null) {
      if (gracefulExit && !testError) send({ input: '\x1b[200~/exit\x1b[201~\r' });
      else send({ stop: true });
    }
    let exitTimer;
    const exitResult = await Promise.race([
      exited,
      new Promise((_, reject) => {
        exitTimer = setTimeout(() => reject(new Error('Astra did not exit within 15s')), 15000);
      }),
    ]).finally(() => clearTimeout(exitTimer));
    await writes;
    if (!testError) {
      if (gracefulExit) {
        assert.equal(exitResult[0], 0, 'normal /exit failed');
        assert.equal(terminal.buffer.active.type, 'normal',
          'normal /exit did not restore the normal screen');
        const normal = lines(terminal.buffer.normal);
        for (const expected of expectedNormalHistory) {
          assert.equal(normal.filter(line => line.includes(expected)).length, 1,
            'committed output was lost or duplicated after /exit: ' + expected + '\n' + normal.join('\n'));
        }
      }
      checkHistory('committed history after exit');
    }
    terminal.dispose();
    fs.rmSync(root, { recursive: true, force: true });
  }
}

(async () => {
  assert(fs.existsSync(binary), 'build astra or set ASTRA_TEST_BINARY');
  const selected = process.env.ASTRA_REFLOW_CASE;
  assert(!selected || ['rapid-drag', 'missing-cpr', 'committed-history', 'short-height', 'draft-resize'].includes(selected),
    'ASTRA_REFLOW_CASE must be rapid-drag, missing-cpr, committed-history, short-height, or draft-resize');
  const continuousDragSizes = [
    ...Array.from({ length: 29 }, (_, i) => [98 - 2 * i, 30 - Math.floor(i / 3)]),
    ...Array.from({ length: 32 }, (_, i) => [44 + 2 * i, 21 + Math.floor(i / 3)]),
  ];
  if (!selected || selected === 'rapid-drag') {
    await journey(continuousDragSizes, { drag: true });
  }
  if (selected === 'short-height') {
    await journey([[100, 15], [100, 30], [100, 10]], { gracefulExit: true });
    return;
  }
  if (selected === 'draft-resize') {
    await journey([[40, 30], [160, 30], [40, 15], [100, 30]], { draft: true });
    return;
  }
  if (!selected || selected === 'missing-cpr') {
    await journey([], { missingReply: true, postResizeCommit: true, gracefulExit: true });
    await journey([], { draft: true, missingReply: true });
  }
  if (!selected || selected === 'committed-history') {
    await journey([], { commitHistory: true, gracefulExit: true });
  }
  if (selected) return;
  await journey([[40, 30], [160, 30], [100, 30], [40, 30], [160, 30]]);
  await journey([[100, 15], [100, 30], [100, 10], [100, 35], [40, 15], [160, 30]]);
  await journey([[40, 30], [160, 30], [40, 15], [100, 30]], { draft: true });
  await journey([[100, 15], [100, 30], [100, 10], [100, 35], [40, 15], [160, 30]],
    { draft: true, historyRows: 18 });
  await journey([], { draft: true });
  await journey([]);
  const rapidSizes = Array.from({ length: 3 }, () => [[40, 30], [160, 30], [100, 15], [100, 30]]).flat();
  await journey(rapidSizes, { rapid: true });
  await journey(rapidSizes, { draft: true, rapid: true });
  await journey(rapidSizes, { draft: true, rapid: true, displacedCursor: true });
})().catch(error => { console.error(error); process.exitCode = 1; });
