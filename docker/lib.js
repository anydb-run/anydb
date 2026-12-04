import { randomBytes } from 'node:crypto'
import { existsSync } from 'node:fs'
import read from '@1-/read'

export const BLUE = '\x1b[1;34m',
  YELLOW = '\x1b[1;33m',
  RED = '\x1b[1;31m',
  RESET = '\x1b[0m',
  SINGLE = 'single',
  DOUBLE = 'double',
  REPLICATION_LI = [SINGLE, DOUBLE],
  NODE_COUNT = { [SINGLE]: 1, [DOUBLE]: 3 },
  CLUSTER_ID_LEN = 24,
  SECRET_ALPHABET =
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789',
  LOOPBACK = '127.0.0.1',
  log = (msg) => console.log(`${BLUE}==>${RESET} ${msg}`),
  warn = (msg) => console.error(`${YELLOW}warning:${RESET} ${msg}`),
  die = (msg) => {
    console.error(`${RED}error:${RESET} ${msg}`)
    process.exit(1)
  },
  isAlnum = (str) => /^[A-Za-z0-9]+$/.test(str),
  isClusterDesc = (str) => /^[A-Za-z0-9_]+$/.test(str),
  replicationCheck = (value) => {
    if (REPLICATION_LI.includes(value)) return value
    die(
      `invalid replication ${value}; choose one of ${REPLICATION_LI.join(', ')}`
    )
  },
  randomClusterId = (len = CLUSTER_ID_LEN) => {
    const bound =
      Math.floor(256 / SECRET_ALPHABET.length) * SECRET_ALPHABET.length
    let out = ''
    while (out.length < len) {
      for (const byte of randomBytes(len * 2)) {
        if (byte < bound) {
          out += SECRET_ALPHABET[byte % SECRET_ALPHABET.length]
          if (out.length === len) break
        }
      }
    }
    return out
  },
  envParse = (text) => {
    const env = {}
    for (const raw of text.split('\n')) {
      const [, key, value] = /^([A-Z0-9_]+)=(.*)$/.exec(raw) ?? []
      if (key) env[key] = value
    }
    return env
  },
  envLoad = async (file) => {
    if (!existsSync(file)) return false
    Object.assign(process.env, envParse(await read(file)))
    return true
  },
  clusterParse = (text) => {
    const line = text
      .split('\n')
      .map((raw) => raw.trim())
      .find((raw) => raw && !raw.startsWith('#'))
    if (!line) return null
    const at = line.indexOf('@'),
      key = line.slice(0, at),
      address_li = line.slice(at + 1).split(','),
      colon = key.indexOf(':')
    if (at <= 0 || colon <= 0) return null
    return {
      desc: key.slice(0, colon),
      id: key.slice(colon + 1),
      address_li
    }
  },
  clusterLine = (desc, id, address_li) =>
    `${desc}:${id}@${address_li.join(',')}\n`,
  nodePortLi = (base, replication) =>
    Array.from({ length: NODE_COUNT[replication] }, (_, index) => base + index),
  coordinatorLi = (port_li) => port_li.map((port) => `${LOOPBACK}:${port}`)
