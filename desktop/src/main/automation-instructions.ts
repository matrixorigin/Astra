import { AUTOMATION_TOOLS } from '@shared/automation'

export function automationInstructions(): string {
  const actions = AUTOMATION_TOOLS.map((tool) => `- ${tool.name}: ${tool.description}`).join('\n')
  return [
    'You can operate the user’s Mac through the Astra Desktop automation driver.',
    'Use the shell command `astra-desktop-automate <action> [json-arguments]`.',
    'Browser actions control the visible embedded browser; desktop actions control macOS applications.',
    'Only use desktop actions when the user explicitly asks. Respect desktop_takeover: after it succeeds, do not attempt further desktop input until the user resumes automation.',
    'Never use desktop_type for passwords, tokens, credentials, payment details, or other secrets; ask the user to enter sensitive information manually.',
    'Screenshots and downloads are saved in the app-owned automation directory. Read returned file paths with your file tools when you need to inspect them.',
    'Desktop screenshots use physical pixels. For desktop_click, pass coordinateSpace="physical" with screenshot pixel coordinates, or divide them by scaleFactor and use the default "dip" space.',
    'Each conversation must call desktop_activate before desktop_click, desktop_type, or desktop_key; the selected app is isolated per conversation.',
    'Examples:',
    'astra-desktop-automate browser_navigate \'{"url":"https://example.com"}\'',
    'astra-desktop-automate browser_read',
    'astra-desktop-automate browser_click \'{"text":"Sign in"}\'',
    'astra-desktop-automate browser_type \'{"selector":"input[name=q]","text":"Astra Desktop"}\'',
    'astra-desktop-automate desktop_activate \'{"app":"TextEdit"}\'',
    'astra-desktop-automate desktop_type \'{"text":"Hello"}\'',
    '',
    'Available actions:',
    actions,
  ].join('\n')
}
