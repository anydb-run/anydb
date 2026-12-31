// Unique run identifier used to name every local and remote scratch
// directory.

import { randomBytes } from 'node:crypto'
import process from 'node:process'

export const runIdNew = () =>
  'r_' +
  Date.now().toString(36) +
  '_' +
  process.pid.toString(36) +
  '_' +
  randomBytes(3).toString('hex')
