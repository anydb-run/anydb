export type SqlValue =
  | null
  | undefined
  | boolean
  | number
  | bigint
  | string
  | Date
  | Uint8Array
  | ArrayBuffer
  | JsonValue

export type JsonValue =
  null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue }

export type Row = Record<string, SqlValue>

export interface D1Meta {
  duration: number
  changes: number
  last_row_id: number | null
  rows_read: number
  rows_written: number
}

export interface D1Result<T = unknown> {
  success: boolean
  results: T[]
  meta: D1Meta
}

export interface D1ExecResult {
  count: number
  duration: number
}

export interface D1PreparedStatement {
  bind(...values: SqlValue[]): D1PreparedStatement
  all<T = Row>(): Promise<D1Result<T>>
  first<T = Row>(): Promise<T | null>
  first<T = SqlValue>(column: string): Promise<T | null>
  raw<T = unknown[]>(opt?: { columnNames?: boolean }): Promise<T[]>
  run(): Promise<D1Result<never>>
}

export interface PgDatabase {
  prepare(sql: string): D1PreparedStatement
  batch(stmt_li: D1PreparedStatement[]): Promise<D1Result[]>
  exec(sql: string): Promise<D1ExecResult>
  begin<T>(fn: (tx: PgDatabase) => Promise<T> | T): Promise<T>
  end(): Promise<void>
  [Symbol.asyncDispose](): Promise<void>
}

export type PgOptionKey = number
export type PgOptionList = [PgOptionKey, unknown][]

export const pgOpen: (
  target: unknown,
  opt_li?: PgOptionList
) => Promise<PgDatabase>

export const pgEnv: (
  env: Record<string, unknown>,
  binding?: string,
  opt_li?: PgOptionList
) => Promise<PgDatabase>

export default pgOpen
