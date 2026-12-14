//! Client command packets of the MariaDB text and prepared statement protocol.

use core::str::from_utf8;

use crate::{
  buf::{Reader, read_lenenc_value, write_cstr, write_lenenc_str, write_u16_le, write_u32_le},
  error::{Error, Result},
  stmt::StmtExecute,
};

/// Close the connection.
pub const COM_QUIT: u8 = 0x01;
/// Select a default database.
pub const COM_INIT_DB: u8 = 0x02;
/// Execute one SQL text statement.
pub const COM_QUERY: u8 = 0x03;
/// List the columns of one table.
pub const COM_FIELD_LIST: u8 = 0x04;
/// Check whether the connection is alive.
pub const COM_PING: u8 = 0x0e;
/// Start a binlog stream at one file position.
pub const COM_BINLOG_DUMP: u8 = 0x12;
/// Register a replica before starting the stream.
pub const COM_REGISTER_SLAVE: u8 = 0x15;
/// MariaDB `COM_UNIMPLEMENTED`; MySQL once used this byte for GTID dump.
pub const COM_UNIMPLEMENTED: u8 = 0x1e;
/// Prepare one SQL text statement.
pub const COM_STMT_PREPARE: u8 = 0x16;
/// Execute one prepared statement.
pub const COM_STMT_EXECUTE: u8 = 0x17;
/// Close one prepared statement.
pub const COM_STMT_CLOSE: u8 = 0x19;
/// Reset one prepared statement.
pub const COM_STMT_RESET: u8 = 0x1a;
/// Fetch rows from an open prepared statement cursor.
pub const COM_STMT_FETCH: u8 = 0x1c;
/// Reset the whole session state.
pub const COM_RESET_CONNECTION: u8 = 0x1f;

/// `COM_FIELD_LIST` arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldList<'a> {
  /// Table name.
  pub table: &'a str,
  /// Field name wildcard, empty for every column.
  pub wildcard: &'a [u8],
}

/// `COM_REGISTER_SLAVE` arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegisterSlave<'a> {
  /// Replica server id.
  pub server_id: u32,
  /// Reported host name; may be empty.
  pub hostname: &'a str,
  /// Reported user; may be empty.
  pub user: &'a str,
  /// Reported password; may be empty.
  pub password: &'a str,
  /// Replica listen port.
  pub port: u16,
  /// Replication recovery rank, always zero in modern clients.
  pub replication_rank: u32,
  /// Master id; the master replaces zero with its own server id.
  pub master_id: u32,
}

/// `COM_BINLOG_DUMP` arguments.
///
/// The file name is the remainder of the payload and is not NUL terminated.
/// An empty name asks the master to resume from `@slave_connect_state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinlogDump<'a> {
  /// First position to send.
  pub pos: u32,
  /// `BINLOG_SEND_ANNOTATE_ROWS_EVENT` and other dump flags.
  pub flags: u16,
  /// Replica server id.
  pub server_id: u32,
  /// Binlog file name, empty in GTID resume mode.
  pub log_name: &'a str,
}

/// `COM_STMT_FETCH` arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StmtFetch {
  /// Prepared statement id owning the cursor.
  pub stmt_id: u32,
  /// Number of rows the client asks for.
  pub num_rows: u32,
}

/// One decoded client command packet body.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Command<'a> {
  /// `COM_QUIT`.
  Quit,
  /// `COM_INIT_DB`.
  InitDb(&'a str),
  /// `COM_QUERY`, with the raw SQL bytes.
  Query(&'a [u8]),
  /// `COM_FIELD_LIST`.
  FieldList(FieldList<'a>),
  /// `COM_PING`.
  Ping,
  /// `COM_BINLOG_DUMP`.
  BinlogDump(BinlogDump<'a>),
  /// `COM_REGISTER_SLAVE`.
  RegisterSlave(RegisterSlave<'a>),
  /// `COM_STMT_PREPARE`, with the raw SQL bytes.
  StmtPrepare(&'a [u8]),
  /// `COM_STMT_EXECUTE`.
  StmtExecute(StmtExecute<'a>),
  /// `COM_STMT_CLOSE`.
  StmtClose(u32),
  /// `COM_STMT_RESET`.
  StmtReset(u32),
  /// `COM_STMT_FETCH`.
  StmtFetch(StmtFetch),
  /// `COM_RESET_CONNECTION`.
  ResetConnection,
}

impl<'a> Command<'a> {
  /// Decodes one command payload, excluding the four-byte packet header.
  ///
  /// `stmt_param_count` is the parameter count the server bound for the
  /// statement referenced by `COM_STMT_EXECUTE`; other commands ignore it.
  ///
  /// # Errors
  ///
  /// Returns an error for an unknown command, a truncated argument, trailing
  /// bytes or malformed UTF-8 in a string argument.
  pub fn decode(payload: &'a [u8], stmt_param_count: u16) -> Result<Self> {
    let Some((&code, body)) = payload.split_first() else {
      return Err(Error::Eof { need: 1, got: 0 });
    };
    match code {
      COM_QUIT => {
        finish(body)?;
        Ok(Self::Quit)
      }
      COM_INIT_DB => {
        // COM_INIT_DB carries the database name as `string<EOF>`, not a
        // NUL terminated string.
        Ok(Self::InitDb(from_utf8(body)?))
      }
      COM_QUERY => Ok(Self::Query(body)),
      COM_FIELD_LIST => {
        let mut r = Reader::new(body);
        let table = r.cstr_str()?;
        Ok(Self::FieldList(FieldList {
          table,
          wildcard: r.rest(),
        }))
      }
      COM_PING => {
        finish(body)?;
        Ok(Self::Ping)
      }
      COM_BINLOG_DUMP => {
        let mut r = Reader::new(body);
        let pos = r.u32_le()?;
        let flags = r.u16_le()?;
        let server_id = r.u32_le()?;
        let log_name = from_utf8(r.rest())?;
        Ok(Self::BinlogDump(BinlogDump {
          pos,
          flags,
          server_id,
          log_name,
        }))
      }
      COM_REGISTER_SLAVE => {
        let mut r = Reader::new(body);
        let server_id = r.u32_le()?;
        let hostname = lenenc_str(&mut r)?;
        let user = lenenc_str(&mut r)?;
        let password = lenenc_str(&mut r)?;
        let port = r.u16_le()?;
        let replication_rank = r.u32_le()?;
        let master_id = r.u32_le()?;
        r.finish()?;
        Ok(Self::RegisterSlave(RegisterSlave {
          server_id,
          hostname,
          user,
          password,
          port,
          replication_rank,
          master_id,
        }))
      }
      COM_UNIMPLEMENTED => Err(Error::CommandUnimplemented(COM_UNIMPLEMENTED)),
      COM_STMT_PREPARE => Ok(Self::StmtPrepare(body)),
      COM_STMT_EXECUTE => Ok(Self::StmtExecute(StmtExecute::decode(
        body,
        stmt_param_count,
      )?)),
      COM_STMT_CLOSE => Ok(Self::StmtClose(statement_id(body)?)),
      COM_STMT_RESET => Ok(Self::StmtReset(statement_id(body)?)),
      COM_STMT_FETCH => {
        let mut r = Reader::new(body);
        let stmt_id = r.u32_le()?;
        let num_rows = r.u32_le()?;
        r.finish()?;
        Ok(Self::StmtFetch(StmtFetch { stmt_id, num_rows }))
      }
      COM_RESET_CONNECTION => {
        finish(body)?;
        Ok(Self::ResetConnection)
      }
      other => Err(Error::UnknownCommand(other)),
    }
  }

  /// Encodes the command payload, excluding the four-byte packet header.
  ///
  /// # Errors
  ///
  /// Returns an error for a string containing a NUL byte or a malformed
  /// prepared statement body.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Quit => out.push(COM_QUIT),
      Self::InitDb(database) => {
        out.push(COM_INIT_DB);
        out.extend_from_slice(database.as_bytes());
      }
      Self::Query(sql) => {
        out.push(COM_QUERY);
        out.extend_from_slice(sql);
      }
      Self::FieldList(field) => {
        out.push(COM_FIELD_LIST);
        write_cstr(out, field.table.as_bytes())?;
        out.extend_from_slice(field.wildcard);
      }
      Self::Ping => out.push(COM_PING),
      Self::BinlogDump(dump) => {
        out.push(COM_BINLOG_DUMP);
        write_u32_le(out, dump.pos);
        write_u16_le(out, dump.flags);
        write_u32_le(out, dump.server_id);
        out.extend_from_slice(dump.log_name.as_bytes());
      }
      Self::RegisterSlave(slave) => {
        out.push(COM_REGISTER_SLAVE);
        write_u32_le(out, slave.server_id);
        write_lenenc_str(out, slave.hostname.as_bytes());
        write_lenenc_str(out, slave.user.as_bytes());
        write_lenenc_str(out, slave.password.as_bytes());
        write_u16_le(out, slave.port);
        write_u32_le(out, slave.replication_rank);
        write_u32_le(out, slave.master_id);
      }
      Self::StmtPrepare(sql) => {
        out.push(COM_STMT_PREPARE);
        out.extend_from_slice(sql);
      }
      Self::StmtExecute(execute) => {
        out.push(COM_STMT_EXECUTE);
        execute.encode(out)?;
      }
      Self::StmtClose(id) => {
        out.push(COM_STMT_CLOSE);
        write_u32_le(out, *id);
      }
      Self::StmtReset(id) => {
        out.push(COM_STMT_RESET);
        write_u32_le(out, *id);
      }
      Self::StmtFetch(fetch) => {
        out.push(COM_STMT_FETCH);
        write_u32_le(out, fetch.stmt_id);
        write_u32_le(out, fetch.num_rows);
      }
      Self::ResetConnection => out.push(COM_RESET_CONNECTION),
    }
    Ok(())
  }
}

fn lenenc_str<'a>(r: &mut Reader<'a>) -> Result<&'a str> {
  Ok(from_utf8(read_lenenc_value(r)?)?)
}

fn finish(body: &[u8]) -> Result<()> {
  if body.is_empty() {
    Ok(())
  } else {
    Err(Error::Trailing(body.len()))
  }
}

fn statement_id(body: &[u8]) -> Result<u32> {
  let mut r = Reader::new(body);
  let id = r.u32_le()?;
  r.finish()?;
  Ok(id)
}
