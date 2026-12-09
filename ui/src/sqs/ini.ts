/** Parse AWS config and credentials files, keeping section names as written. */
export function parseIni(text: string): Record<string, Record<string, string>> {
  const sections: Record<string, Record<string, string>> = Object.create(null)
  let section: Record<string, string> | undefined
  let optionIndent = Infinity

  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim()
    if (!line || line.startsWith('#') || line.startsWith(';')) continue

    const header = /^\[([^\]]+)\]\s*(?:[;#].*)?$/.exec(line)
    if (header) {
      section = sections[header[1].trim()] ??= Object.create(null)
      optionIndent = Infinity
      continue
    }

    const indent = raw.length - raw.trimStart().length
    const equals = line.indexOf('=')
    if (!section || indent > optionIndent || equals < 1) continue
    section[line.slice(0, equals).trim().toLowerCase()] = line.slice(equals + 1).trim()
    optionIndent = indent
  }
  return sections
}
