// Output formatting for concurrent host runs and for JSON message streams.

import { stderr } from 'node:process'
import { log } from 'zx'

// Keep the command and stderr lines that `$.verbose = 1` normally prints, but
// drop stdout: `--message-format=json` emits one huge JSON object per line and
// would bury every other host's output.
export const jsonLog = (entry) => {
  if (entry.kind !== 'stdout') {
    log(entry)
  }
}

// Prefix every output line of one host. Each stream keeps its own decoder and
// partial-line buffer, so a chunk boundary in the middle of a multi-byte
// character or a line never mixes stdout and stderr.
export const hostLog = (name) => {
  const prefix = name + ' | ',
    streamNew = () => ({ decoder: new TextDecoder('utf-8'), pending: '' }),
    out_stream = streamNew(),
    err_stream = streamNew(),
    writeChunk = (stream, data) => {
      const line_li = (
        stream.pending + stream.decoder.decode(data, { stream: true })
      ).split('\n')
      stream.pending = line_li.pop()
      for (const line of line_li) {
        const text = line.endsWith('\r') ? line.slice(0, -1) : line
        stderr.write((text === '' ? '' : prefix + text) + '\n')
      }
    }
  return (entry) => {
    const { kind, verbose, data } = entry
    if (kind === 'stdout' || kind === 'stderr') {
      if (!verbose) return
      writeChunk(kind === 'stdout' ? out_stream : err_stream, data)
      return
    }
    // zx appends a final EOL chunk to a stream that does not end with a
    // newline, which flushes the buffered partial line by itself; flushing
    // again on `end` would print a spurious blank line.
    log(entry)
  }
}
