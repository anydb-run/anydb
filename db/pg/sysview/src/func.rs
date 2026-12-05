//! Evaluation of the PostgreSQL 19 system information functions.
//!
//! `SysFuncEval` owns the mutable GUC overrides a session applies through
//! `set_config`, so `current_setting` sees the same value on the next call.
//! Definition functions delegate to `anydb_pg_gen`, keeping one deparser for
//! `pg_get_expr`, `pg_get_viewdef` and `EXPLAIN`.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{Oid, OwnedDatum, PgArray, SchemaId, SqlType, TenantId};
use anydb_catalog::{ConstraintMeta, IndexMeta, TableMeta};
use anydb_pg_gen::{
  ArgMode, FunctionArgMeta, FunctionMeta, format_type, pg_get_constraintdef, pg_get_expr,
  pg_get_function_arguments, pg_get_function_identity_arguments, pg_get_function_result,
  pg_get_functiondef, pg_get_indexdef, pg_get_partbounddef, pg_get_partkeydef, pg_get_ruledef,
  pg_get_triggerdef, pg_get_viewdef, quote_ident, quote_literal,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  advisory::{AdvisoryKey, AdvisoryLockState},
  dict,
  error::{Error, Result},
  oid::snapshot_oid_map,
  relation::{INFORMATION_SCHEMA, PG_CATALOG, relation_in},
  scan::{SysContext, effective_index_li},
  source::{MetaSource, schema_pg_oid},
  usage,
};

/// Scalar result of one system function.
#[derive(Debug, Clone, PartialEq)]
pub enum FuncValue {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// Integer or OID.
  Int(i64),
  /// Floating point.
  Float(f64),
  /// Text.
  Text(String),
  /// `numeric` in text notation.
  Numeric(String),
  /// Flat packed PostgreSQL array.
  Array(PgArray),
}

impl FuncValue {
  /// Borrows text.
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(text) | Self::Numeric(text) => Some(text),
      _ => None,
    }
  }

  /// Converts to `i64`.
  pub fn as_i64(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      Self::Float(value) => Some(*value as i64),
      Self::Bool(value) => Some(i64::from(*value)),
      Self::Text(text) | Self::Numeric(text) => text.parse().ok(),
      Self::Array(_) | Self::Null => None,
    }
  }

  /// Converts to `bool`.
  pub fn as_bool(&self) -> Option<bool> {
    match self {
      Self::Bool(value) => Some(*value),
      Self::Int(value) => Some(*value != 0),
      Self::Text(text) => match text.to_ascii_lowercase().as_str() {
        "t" | "true" | "on" | "yes" | "1" => Some(true),
        "f" | "false" | "off" | "no" | "0" => Some(false),
        _ => None,
      },
      _ => None,
    }
  }
}

/// Evaluator bound to one session and one catalog source.
pub struct SysFuncEval<'a, S: MetaSource> {
  /// Session metadata.
  pub ctx: &'a SysContext,
  /// Catalog source used by size and definition functions.
  pub source: &'a S,
  setting_map: HashMap<String, String>,
  setting_order: Vec<String>,
}

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Builds an evaluator and seeds the GUC overrides from the context.
  pub fn new(ctx: &'a SysContext, source: &'a S) -> Self {
    let mut setting_map = HashMap::new();
    let mut setting_order = Vec::with_capacity(ctx.setting_li.len());
    for (name, value) in &ctx.setting_li {
      setting_map.insert(name.to_ascii_lowercase(), value.clone());
      setting_order.push(name.to_ascii_lowercase());
    }
    Self {
      ctx,
      source,
      setting_map,
      setting_order,
    }
  }

  /// Evaluates one system function.
  pub fn eval(&mut self, name: &str, arg_li: &[FuncValue]) -> Result<FuncValue> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
      "version" => Ok(FuncValue::Text(String::from(
        "PostgreSQL 19.0 on anydb 0.1",
      ))),
      "current_database" | "current_catalog" => {
        Ok(FuncValue::Text(self.ctx.session.db_name.clone()))
      }
      "current_schema" => Ok(
        self
          .resolve_current_schema()
          .map_or(FuncValue::Null, FuncValue::Text),
      ),
      "current_schemas" => {
        let include_implicit = arg_li.first().and_then(FuncValue::as_bool).unwrap_or(false);
        Ok(FuncValue::Array(
          self.current_schema_array(include_implicit)?,
        ))
      }
      "current_user" | "session_user" | "current_role" | "user" => {
        Ok(FuncValue::Text(self.ctx.session.user_name.clone()))
      }
      "current_tenant" => Ok(FuncValue::Text(self.ctx.session.tenant_name.clone())),
      "pg_backend_pid" => Ok(FuncValue::Int(i64::from(self.ctx.backend_pid))),
      "pg_is_in_recovery" => Ok(FuncValue::Bool(false)),
      "pg_is_wal_replay_paused" => Ok(FuncValue::Bool(false)),
      "pg_is_other_temp_schema" => {
        if matches!(arg_li.first(), Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        Ok(FuncValue::Bool(false))
      }
      "pg_relation_is_publishable" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_relation_is_publishable")? as u32;
        Ok(FuncValue::Bool(
          self
            .source
            .table_by_oid(self.ctx.session.tenant_id, self.ctx.session.db_id, oid)
            .is_some(),
        ))
      }
      "pg_encoding_to_char" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let encoding = self.int_arg(arg_li, 0, "pg_encoding_to_char")?;
        Ok(FuncValue::Text(String::from(match encoding {
          6 => "UTF8",
          0 => "SQL_ASCII",
          1 => "EUC_JP",
          _ => "UTF8",
        })))
      }
      "pg_get_keywords" => Ok(FuncValue::Text(String::from(
        "abort,absolute,access,action,add,admin,after,aggregate,all,also,alter,always,analyse,analyze,and,any,array,as,asc,asensitive,assertion,assignment,asymmetric,at,atomic,attach,attribute,authorization,backward,before,begin,between,bigint,binary,bit,boolean,both,breadth,by,cache,call,called,cascade,cascaded,case,cast,catalog,catalog_name,chain,char,character,characteristics,check,checkpoint,class,close,cluster,coalesce,collate,collation,column,columns,comment,comments,commit,committed,compression,concurrently,configuration,conflict,connection,constraint,constraints,content,continue,conversion,copy,cost,create,cross,csv,cube,current,current_catalog,current_date,current_role,current_schema,current_time,current_timestamp,current_user,cursor,cycle,data,database,day,deallocate,dec,decimal,declare,default,defaults,deferrable,deferred,definer,delete,delimiter,delimiters,depends,depth,desc,detach,dictionary,disable,discard,distinct,do,document,domain,double,drop,each,else,enable,encoding,encrypted,end,enum,error,escape,event,except,exclude,excluding,exclusive,execute,exists,explain,expression,extension,external,extract,false,family,fetch,filter,finalize,first,float,following,for,force,foreign,format,forward,freeze,from,full,function,functions,generated,global,grant,granted,greatest,group,grouping,groups,handler,having,header,hold,hour,identity,if,ilike,immediate,immutable,implicit,import,in,include,including,increment,indent,index,indexes,inherit,inherits,initially,inline,inner,inout,input,insensitive,insert,instead,int,integer,intersect,interval,into,invoker,is,isnull,isolation,join,json,json_array,json_arrayagg,json_exists,json_object,json_objectagg,json_query,json_scalar,json_serialize,json_table,json_value,keep,key,keys,label,language,large,last,lateral,leading,leakproof,least,left,level,like,limit,listen,load,local,localtime,localtimestamp,location,lock,locked,logged,mapping,match,matched,materialized,maxvalue,merge,merge_action,method,minute,minvalue,mode,month,move,name,names,national,natural,nchar,nclob,new,next,nfc,nfd,nfkc,nfkd,no,none,nothing,not,notnull,nowait,null,nullif,nulls,numeric,object,of,off,offset,oids,old,omit,on,only,operator,option,options,or,order,ordinality,others,out,outer,over,overlaps,overlay,overriding,owned,owner,parallel,parameter,parser,partial,partition,passing,password,past,path,placing,plan,plans,policy,position,preceding,precision,prepare,prepared,preserve,primary,prior,privileges,procedural,procedure,procedures,program,publication,quote,range,read,real,reassign,recheck,recursive,ref,references,referencing,refresh,reindex,relative,release,rename,repeatable,replace,replica,reset,restart,restrict,return,returning,returns,revoke,right,role,rollback,rollup,routine,routines,row,rows,rule,savepoint,scalar,schema,schemas,scroll,search,second,security,select,sequence,sequences,serializable,server,session,session_user,set,sets,share,show,similar,simple,skip,smallint,snapshot,some,sql,stable,standalone,start,statement,statistics,stdin,stdout,storage,stored,strict,string,strip,subscription,substring,support,symmetric,sysid,system,system_user,table,tables,tablesample,tablespace,temp,template,temporary,text,then,ties,time,timestamp,to,trailing,transaction,transform,treat,trigger,trim,true,truncate,trusted,type,types,uescape,unbounded,uncommitted,unencrypted,union,unique,unknown,unlisten,unlogged,until,update,user,using,vacuum,valid,validate,validator,value,varchar,variadic,varying,verbose,version,view,views,volatile,when,where,whitespace,window,with,within,without,work,wrapper,write,xml,xmlattributes,xmlconcat,xmlelement,xmlexists,xmlforest,xmlnamespaces,xmlparse,xmlpi,xmlroot,xmlserialize,xmltable,year,yes,zone",
      ))),
      "nextval" => {
        let Some(value) = arg_li.first() else {
          return Ok(FuncValue::Null);
        };
        let resolved = match value {
          FuncValue::Null => return Ok(FuncValue::Null),
          FuncValue::Text(text) => self.sequence_by_name(text),
          FuncValue::Int(oid) => self.sequence_by_oid(*oid as u32),
          FuncValue::Numeric(text) => text
            .parse::<u32>()
            .ok()
            .and_then(|oid| self.sequence_by_oid(oid)),
          _ => None,
        };
        let Some((schema_id, name)) = resolved else {
          return Err(Error::NotFound(String::from("sequence")));
        };
        let Some(state) = &self.ctx.sequence else {
          return Err(Error::NotFound(String::from("sequence state")));
        };
        let next = state.borrow_mut().nextval(
          self.ctx.session.tenant_id,
          self.ctx.session.db_id,
          schema_id,
          &name,
        );
        Ok(FuncValue::Int(next))
      }
      "pg_tablespace_location" => Ok(FuncValue::Text(String::new())),
      "current_setting" => self.current_setting(arg_li),
      "set_config" => self.set_config(arg_li),
      "pg_show_all_settings" => {
        let mut text = String::new();
        for name in &self.setting_order {
          if let Some(value) = self.setting_map.get(name) {
            text.push_str(name);
            text.push('=');
            text.push_str(value);
            text.push('\n');
          }
        }
        Ok(FuncValue::Text(text))
      }
      "pg_get_expr" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let raw = self.text_arg(arg_li, 0, "pg_get_expr")?;
        let rel_oid = arg_li.get(1).and_then(FuncValue::as_i64).unwrap_or(0) as u32;
        let pretty = arg_li.get(2).and_then(FuncValue::as_bool).unwrap_or(false);
        Ok(FuncValue::Text(pg_get_expr(
          raw.as_bytes(),
          rel_oid,
          pretty,
        )?))
      }
      "pg_get_indexdef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_indexdef")? as u32;
        let col_no = arg_li.get(1).and_then(FuncValue::as_i64).unwrap_or(0) as i32;
        let pretty = arg_li.get(2).and_then(FuncValue::as_bool).unwrap_or(false);
        let (schema, table, index) = self
          .find_index(oid)
          .ok_or_else(|| Error::NotFound(format!("index {oid}")))?;
        Ok(FuncValue::Text(pg_get_indexdef(
          &schema, &table, &index, col_no, pretty,
        )?))
      }
      "pg_get_constraintdef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_constraintdef")? as u32;
        let pretty = arg_li.get(1).and_then(FuncValue::as_bool).unwrap_or(false);
        let (schema, table, constraint) = self
          .find_constraint(oid)
          .ok_or_else(|| Error::NotFound(format!("constraint {oid}")))?;
        Ok(FuncValue::Text(pg_get_constraintdef(
          &schema,
          &table,
          &constraint,
          pretty,
        )?))
      }
      "pg_get_triggerdef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_triggerdef")? as u32;
        let pretty = arg_li.get(1).and_then(FuncValue::as_bool).unwrap_or(false);
        let trigger = self
          .find_in_scope(|tenant, db| self.source.trigger_by_oid(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("trigger {oid}")))?;
        Ok(FuncValue::Text(pg_get_triggerdef(&trigger, pretty)))
      }
      "pg_get_ruledef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_ruledef")? as u32;
        let pretty = arg_li.get(1).and_then(FuncValue::as_bool).unwrap_or(false);
        let rule = self
          .find_in_scope(|tenant, db| self.source.rule_by_oid(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("rule {oid}")))?;
        Ok(FuncValue::Text(pg_get_ruledef(&rule, pretty)))
      }
      "pg_get_partkeydef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_partkeydef")? as u32;
        let (strategy, col_li) = self
          .find_in_scope(|tenant, db| self.source.partition_key(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("partitioned table {oid}")))?;
        let col_ref_li: Vec<&str> = col_li.iter().map(String::as_str).collect();
        Ok(FuncValue::Text(pg_get_partkeydef(strategy, &col_ref_li)))
      }
      "pg_get_partbounddef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_partbounddef")? as u32;
        let bound = self
          .find_in_scope(|tenant, db| self.source.partition_bound(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("partition {oid}")))?;
        Ok(FuncValue::Text(pg_get_partbounddef(&bound)))
      }
      "pg_get_functiondef"
      | "pg_get_function_arguments"
      | "pg_get_function_identity_arguments"
      | "pg_get_function_result" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_functiondef")? as u32;
        let func = self.function_meta(oid)?;
        Ok(FuncValue::Text(match lower.as_str() {
          "pg_get_functiondef" => pg_get_functiondef(&func, false),
          "pg_get_function_arguments" => pg_get_function_arguments(&func),
          "pg_get_function_identity_arguments" => pg_get_function_identity_arguments(&func),
          _ => pg_get_function_result(&func),
        }))
      }
      "pg_get_viewdef" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let pretty = arg_li.get(1).and_then(FuncValue::as_bool).unwrap_or(false);
        match arg_li.first() {
          Some(FuncValue::Int(oid)) => {
            let oid = u32::try_from(*oid).map_err(|_| Error::InvalidArgument {
              function: String::from("pg_get_viewdef"),
              reason: "view OID is out of range",
            })?;
            let mut definition = None;
            for (tenant, db) in self.ctx.scope_li(self.source) {
              if let Some(raw) = self.source.view_definition(tenant, db, oid) {
                definition = Some(raw);
                break;
              }
            }
            let raw = definition.ok_or_else(|| Error::NotFound(format!("view {oid}")))?;
            Ok(FuncValue::Text(pg_get_viewdef(raw.as_bytes(), pretty)?))
          }
          Some(FuncValue::Text(text)) => {
            if let Some(oid) = self.regclass_oid(text) {
              for (tenant, db) in self.ctx.scope_li(self.source) {
                if let Some(raw) = self.source.view_definition(tenant, db, oid) {
                  return Ok(FuncValue::Text(pg_get_viewdef(raw.as_bytes(), pretty)?));
                }
              }
            }
            Ok(FuncValue::Text(pg_get_viewdef(text.as_bytes(), pretty)?))
          }
          _ => Err(Error::InvalidArgument {
            function: String::from("pg_get_viewdef"),
            reason: "argument is not a view OID or definition",
          }),
        }
      }
      "quote_ident" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let text = self.text_arg(arg_li, 0, "quote_ident")?;
        Ok(FuncValue::Text(quote_ident(text)))
      }
      "quote_literal" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let text = self.text_arg(arg_li, 0, "quote_literal")?;
        Ok(FuncValue::Text(quote_literal(text)))
      }
      "format_type" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "format_type")? as u32;
        let typmod = arg_li.get(1).and_then(FuncValue::as_i64).unwrap_or(-1) as i32;
        let sql_type = SqlType::from_oid(Oid(oid)).unwrap_or(SqlType::Unknown);
        Ok(FuncValue::Text(format_type(sql_type, typmod)))
      }
      "pg_typeof" => {
        let sql_type = match arg_li.first() {
          Some(FuncValue::Int(_)) => SqlType::Int8,
          Some(FuncValue::Bool(_)) => SqlType::Bool,
          Some(FuncValue::Float(_)) => SqlType::Float8,
          Some(FuncValue::Text(_)) => SqlType::Text,
          Some(FuncValue::Numeric(_)) => SqlType::Numeric,
          _ => SqlType::Unknown,
        };
        Ok(FuncValue::Text(String::from(sql_type.name())))
      }
      "to_regclass" => {
        let Some(text) = arg_li.first().and_then(FuncValue::as_text) else {
          return Ok(FuncValue::Null);
        };
        Ok(
          self
            .regclass_oid(text)
            .map_or(FuncValue::Null, |oid| FuncValue::Int(i64::from(oid))),
        )
      }
      "has_table_privilege"
      | "has_database_privilege"
      | "has_schema_privilege"
      | "has_function_privilege"
      | "has_sequence_privilege"
      | "pg_has_role" => Ok(FuncValue::Bool(true)),
      "obj_description" | "shobj_description" | "col_description" => Ok(FuncValue::Null),
      "pg_relation_size" | "pg_table_size" | "pg_total_relation_size" => match arg_li.first() {
        None | Some(FuncValue::Null) => Ok(FuncValue::Null),
        Some(FuncValue::Text(name)) => {
          let oid = self
            .regclass_oid(name)
            .ok_or_else(|| Error::UnknownRelation(name.clone()))?;
          Ok(FuncValue::Int(self.relation_byte(oid) as i64))
        }
        Some(_) => {
          let oid = self.int_arg(arg_li, 0, "pg_relation_size")? as u32;
          Ok(FuncValue::Int(self.relation_byte(oid) as i64))
        }
      },
      "pg_database_size" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        self.database_size(arg_li)
      }
      "pg_tablespace_size" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        Ok(FuncValue::Int(0))
      }
      "pg_size_pretty" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let byte = self.int_arg(arg_li, 0, "pg_size_pretty")?;
        Ok(FuncValue::Text(usage::pg_size_pretty(byte)))
      }
      "pg_blocking_pids" => Ok(FuncValue::Text(String::from("{}"))),
      "pg_cancel_backend" | "pg_terminate_backend" => Ok(FuncValue::Bool(true)),
      "pg_get_userbyid" => {
        if matches!(arg_li.first(), None | Some(FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let oid = self.int_arg(arg_li, 0, "pg_get_userbyid")? as u32;
        let name = self
          .find_in_scope(|tenant, _| self.source.role_by_oid(tenant, oid))
          .map_or_else(
            || self.ctx.session.user_name.clone(),
            |role| role.name.to_string(),
          );
        Ok(FuncValue::Text(name))
      }
      "aclexplode" => Ok(FuncValue::Text(String::from("{}"))),
      "pg_advisory_lock" => self.advisory(arg_li, false, true),
      "pg_try_advisory_lock" => self.advisory(arg_li, false, false),
      "pg_advisory_xact_lock" => self.advisory(arg_li, true, true),
      "pg_try_advisory_xact_lock" => self.advisory(arg_li, true, false),
      "pg_advisory_unlock" => {
        if arg_li.iter().any(|val| matches!(val, FuncValue::Null)) {
          return Ok(FuncValue::Null);
        }
        let key = self.advisory_key("pg_advisory_unlock", arg_li)?;
        let table = self.advisory_table("pg_advisory_unlock")?;
        let session = self.advisory_session();
        Ok(FuncValue::Bool(table.borrow_mut().release(session, key)))
      }
      "pg_advisory_unlock_all" => {
        let table = self.advisory_table("pg_advisory_unlock_all")?;
        table.borrow_mut().release_session(self.advisory_session());
        Ok(FuncValue::Bool(true))
      }
      _ => Err(Error::NotFound(format!("function {name}"))),
    }
  }

  /// Finds an index by its PostgreSQL OID.
  /// Searches every visible scope for the first matching descriptor.
  fn find_in_scope<T>(
    &self,
    mut find: impl FnMut(TenantId, anydb_base::DatabaseId) -> Option<T>,
  ) -> Option<T> {
    for (tenant, db) in self.ctx.scope_li(self.source) {
      if let Some(value) = find(tenant, db) {
        return Some(value);
      }
    }
    None
  }

  fn find_index(&self, oid: u32) -> Option<(String, TableMeta, IndexMeta)> {
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(item, _)| item.pg_oid == oid)
          .map(|(item, _)| item);
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Finds a constraint by its derived PostgreSQL OID.
  fn find_constraint(&self, oid: u32) -> Option<(String, TableMeta, ConstraintMeta)> {
    let oids = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = table
          .meta
          .constraint_li
          .iter()
          .enumerate()
          .find(|(slot, _)| oids.constraint(table.meta.pg_oid, *slot as u32) == Some(oid))
          .map(|(_, constraint)| constraint.clone());
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Builds a function descriptor from `pg_proc` dictionary or registered user routines.
  fn function_meta(&self, oid: u32) -> Result<FunctionMeta> {
    if let Some(row) = dict::proc_by_oid(oid) {
      let arg_li = row
        .arg_li
        .iter()
        .map(|arg_oid| FunctionArgMeta {
          mode: ArgMode::In,
          name: None,
          sql_type: SqlType::from_oid(Oid(*arg_oid)).unwrap_or(SqlType::Unknown),
          typmod: -1,
          default_expr: None,
        })
        .collect();
      return Ok(FunctionMeta {
        schema: String::from("pg_catalog"),
        name: String::from(row.name),
        arg_li,
        return_type: SqlType::from_oid(Oid(row.rettype)).unwrap_or(SqlType::Unknown),
        language: if row.lang == 13 {
          String::from("c")
        } else {
          String::from("internal")
        },
        body: String::from(row.src),
        expression_body: false,
      });
    }
    let routine = self
      .source
      .routine_li()
      .into_iter()
      .find(|r| r.oid == oid)
      .ok_or_else(|| Error::NotFound(format!("function {oid}")))?;
    let schema = self.routine_schema_name(routine.namespace_oid);
    let language = dict::LANGUAGE_LI
      .iter()
      .find(|lang| lang.oid == routine.lang)
      .map_or_else(|| String::from("sql"), |lang| String::from(lang.name));
    let arg_li = routine
      .arg_ty_li
      .iter()
      .enumerate()
      .map(|(idx, arg_oid)| FunctionArgMeta {
        mode: ArgMode::In,
        name: routine
          .arg_name_li
          .get(idx)
          .filter(|n| !n.is_empty())
          .cloned(),
        sql_type: oid_to_sql_type(*arg_oid),
        typmod: -1,
        default_expr: None,
      })
      .collect();
    Ok(FunctionMeta {
      schema,
      name: routine.name,
      arg_li,
      return_type: oid_to_sql_type(routine.rettype),
      language,
      body: routine.src,
      expression_body: false,
    })
  }

  fn routine_schema_name(&self, namespace_oid: u32) -> String {
    if namespace_oid == 11 {
      return String::from(PG_CATALOG);
    }
    if namespace_oid == 0 || namespace_oid == 2_200 {
      return String::from("public");
    }
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(schema) = self.source.schema_at(tenant, db, index) {
        if schema_pg_oid(schema.schema_id) == namespace_oid {
          return schema.name.to_string();
        }
        index += 1;
      }
    }
    String::from("public")
  }

  /// Resolves a table by OID and returns its storage size.
  fn relation_byte(&self, oid: u32) -> u64 {
    let table = self
      .source
      .table_by_oid(self.ctx.session.tenant_id, self.ctx.session.db_id, oid);
    let Some(table) = table else {
      return 0;
    };
    let usage_byte = self.ctx.usage.table_byte(
      self.ctx.session.tenant_id,
      self.ctx.session.db_id,
      table.meta.table_id,
    );
    if usage_byte != 0 {
      return usage_byte;
    }
    let live_col_li = table.active_col_li().count() as u64;
    live_col_li.saturating_mul(8)
  }

  /// Builds the `current_schemas` array of visible schema names.
  fn current_schema_array(&self, include_implicit: bool) -> Result<PgArray> {
    let mut item_li: Vec<OwnedDatum> = Vec::new();
    if include_implicit {
      item_li.push(OwnedDatum::Text(PG_CATALOG.into()));
    }
    if let Some(raw) = self.setting_map.get("search_path") {
      for part in raw.split(',') {
        let schema = part.trim().trim_matches('"');
        if schema.is_empty() || schema == "$user" {
          continue;
        }
        if include_implicit && schema.eq_ignore_ascii_case(PG_CATALOG) {
          continue;
        }
        item_li.push(OwnedDatum::Text(schema.into()));
      }
    }
    PgArray::from_owned_slice(SqlType::Name, &item_li).map_err(|_| Error::InvalidArgument {
      function: String::from("current_schemas"),
      reason: "cannot encode schema array",
    })
  }

  /// Resolves a sequence by its possibly qualified name.
  fn sequence_by_name(&self, text: &str) -> Option<(SchemaId, String)> {
    let trimmed = text.trim();
    let unquote = |part: &str| {
      let t = part.trim();
      if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        t[1..t.len() - 1].to_owned()
      } else {
        t.to_ascii_lowercase()
      }
    };
    let (schema_name, seq_name) = match trimmed.split_once('.') {
      Some((schema, name)) => (Some(unquote(schema)), unquote(name)),
      None => (None, unquote(trimmed)),
    };
    let tenant = self.ctx.session.tenant_id;
    let db = self.ctx.session.db_id;
    let schema_li: Vec<SchemaId> = match schema_name {
      Some(schema) => vec![self.schema_id(&schema)?],
      None => self
        .search_path()
        .into_iter()
        .filter_map(|schema| self.schema_id(&schema))
        .collect(),
    };
    for schema_id in schema_li {
      let mut index = 0;
      while let Some(meta) = self.source.sequence_at(tenant, db, index) {
        index += 1;
        if meta.schema_id == schema_id && meta.name.as_str() == seq_name {
          return Some((schema_id, seq_name));
        }
      }
    }
    None
  }

  /// Resolves a sequence by its PostgreSQL OID.
  fn sequence_by_oid(&self, oid: u32) -> Option<(SchemaId, String)> {
    let tenant = self.ctx.session.tenant_id;
    let db = self.ctx.session.db_id;
    let mut index = 0;
    while let Some(meta) = self.source.sequence_at(tenant, db, index) {
      index += 1;
      if meta.pg_oid == oid {
        return Some((meta.schema_id, meta.name.as_str().to_owned()));
      }
    }
    None
  }

  /// Resolves a possibly qualified relation name (table, view, index, sequence) to its OID.
  pub fn regclass_oid(&self, text: &str) -> Option<u32> {
    let trimmed = text.trim();
    if let Ok(oid) = trimmed.parse::<u32>() {
      return Some(oid);
    }
    let unquote = |part: &str| {
      let t = part.trim();
      if t.len() >= 2 && t.starts_with('"') && t.ends_with('"') {
        t[1..t.len() - 1].to_owned()
      } else {
        t.to_ascii_lowercase()
      }
    };
    let (schema_name, rel_name) = match trimmed.split_once('.') {
      Some((schema, name)) => (Some(unquote(schema)), unquote(name)),
      None => (None, unquote(trimmed)),
    };
    if let Some(schema) = schema_name {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      let schema_id = self.schema_id(&schema)?;
      return self.relation_oid_in_schema(schema_id, &rel_name);
    }
    for schema in self.search_path() {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      if let Some(schema_id) = self.schema_id(&schema)
        && let Some(oid) = self.relation_oid_in_schema(schema_id, &rel_name)
      {
        return Some(oid);
      }
    }
    None
  }

  fn relation_oid_in_schema(&self, schema_id: SchemaId, rel_name: &str) -> Option<u32> {
    let tenant = self.ctx.session.tenant_id;
    let db = self.ctx.session.db_id;
    if let Some(table) = self.source.table_by_name(tenant, db, schema_id, rel_name) {
      return Some(table.meta.pg_oid);
    }
    let mut view_idx = 0;
    while let Some(view) = self.source.view_at(tenant, db, view_idx) {
      if view.schema_id == schema_id && view.name.as_str() == rel_name {
        return Some(view.view_id);
      }
      view_idx += 1;
    }
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    let mut seq_idx = 0;
    while let Some(sequence) = self.source.sequence_at(tenant, db, seq_idx) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == rel_name {
        return if sequence.pg_oid > 0 {
          Some(sequence.pg_oid)
        } else {
          oid_map.sequence(db, schema_id, seq_idx as u32)
        };
      }
      seq_idx += 1;
    }
    let mut table_idx = 0;
    while let Some(table) = self.source.table_at(tenant, db, table_idx) {
      if table.meta.schema_id == schema_id
        && let Some((idx, _)) = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(idx, _)| idx.name.as_str() == rel_name)
      {
        return Some(idx.pg_oid);
      }
      table_idx += 1;
    }
    None
  }

  /// Resolves the first existing schema along `search_path`.
  fn resolve_current_schema(&self) -> Option<String> {
    let raw = self
      .setting_map
      .get("search_path")
      .map_or("public", String::as_str);
    for part in raw.split(',') {
      let trimmed = part.trim().trim_matches('"');
      let candidate = if trimmed == "$user" {
        self.ctx.session.user_name.as_str()
      } else {
        trimmed
      };
      if candidate.is_empty() {
        continue;
      }
      if self.schema_id(candidate).is_some() {
        return Some(String::from(candidate));
      }
    }
    None
  }

  /// Resolves an explicit schema name in the session database.
  fn schema_id(&self, name: &str) -> Option<SchemaId> {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      return Some(SchemaId::new(0));
    }
    if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      return Some(SchemaId::new(u64::MAX));
    }
    let tenant = self.ctx.session.tenant_id;
    let db = self.ctx.session.db_id;
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(tenant, db, index) {
      if schema.name.as_str().eq_ignore_ascii_case(name) {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  /// Schemas of the implicit and explicit `search_path`, in lookup order.
  fn search_path(&self) -> Vec<String> {
    let mut path = vec![String::from(PG_CATALOG)];
    if let Some(raw) = self.setting_map.get("search_path") {
      for part in raw.split(',') {
        let schema = part.trim().trim_matches('"');
        if schema.is_empty() || schema == "$user" || schema.eq_ignore_ascii_case(PG_CATALOG) {
          continue;
        }
        path.push(String::from(schema));
      }
    }
    path
  }

  /// Implements both `pg_database_size(oid)` and `pg_database_size(name)`.
  fn database_size(&self, arg_li: &[FuncValue]) -> Result<FuncValue> {
    let target = match arg_li.first() {
      Some(FuncValue::Int(oid)) => Some((Some(*oid as u32), None)),
      Some(FuncValue::Text(name)) => Some((None, Some(name.clone()))),
      _ => None,
    };
    let Some((oid, name)) = target else {
      return Err(Error::InvalidArgument {
        function: String::from("pg_database_size"),
        reason: "argument is not a database OID or name",
      });
    };
    for tenant in self.visible_tenant_li() {
      let mut index = 0;
      while let Some(meta) = self.source.database_at(tenant, index) {
        let matched = match (&oid, &name) {
          (Some(oid), _) => meta.pg_oid == *oid,
          (_, Some(name)) => meta.name.as_str() == name.as_str(),
          _ => false,
        };
        if matched && self.ctx.session.admits(tenant, meta.db_id) {
          return Ok(FuncValue::Int(self.ctx.usage.database_byte(
            &self.ctx.session,
            tenant,
            meta.db_id,
          ) as i64));
        }
        index += 1;
      }
    }
    match name {
      Some(name) => Err(Error::UndefinedDatabase(name)),
      None => Ok(FuncValue::Null),
    }
  }

  /// Tenants the session may enumerate.
  fn visible_tenant_li(&self) -> Vec<TenantId> {
    let mut tenant_li = Vec::new();
    let mut index = 0;
    while let Some(tenant) = self.source.tenant_at(index) {
      tenant_li.push(tenant);
      index += 1;
    }
    if tenant_li.is_empty() {
      tenant_li.push(self.ctx.session.tenant_id);
    }
    tenant_li
  }

  /// Looks up a table descriptor by OID under the session clamp.
  pub fn table_by_oid(&self, oid: u32) -> Option<TableMeta> {
    self
      .source
      .table_by_oid(self.ctx.session.tenant_id, self.ctx.session.db_id, oid)
      .map(|table| table.meta)
  }

  fn current_setting(&self, arg_li: &[FuncValue]) -> Result<FuncValue> {
    let name = self.text_arg(arg_li, 0, "current_setting")?;
    let lower = name.to_ascii_lowercase();
    let missing_ok = arg_li.get(1).and_then(FuncValue::as_bool).unwrap_or(false);
    match self.setting_map.get(&lower) {
      Some(value) => Ok(FuncValue::Text(value.clone())),
      None if missing_ok => Ok(FuncValue::Null),
      None => Err(Error::InvalidArgument {
        function: String::from("current_setting"),
        reason: "unrecognized configuration parameter",
      }),
    }
  }

  fn set_config(&mut self, arg_li: &[FuncValue]) -> Result<FuncValue> {
    let name = self.text_arg(arg_li, 0, "set_config")?.to_ascii_lowercase();
    let value = String::from(self.text_arg(arg_li, 1, "set_config")?);
    if !self.setting_map.contains_key(&name) {
      self.setting_order.push(name.clone());
    }
    self.setting_map.insert(name, value.clone());
    Ok(FuncValue::Text(value))
  }

  fn advisory_session(&self) -> u64 {
    u64::try_from(self.ctx.backend_pid).unwrap_or(0)
  }

  fn advisory_table(&self, function: &str) -> Result<&Rc<RefCell<AdvisoryLockState>>> {
    self
      .ctx
      .advisory
      .as_ref()
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "advisory lock table is not attached",
      })
  }

  fn advisory_key(&self, function: &str, arg_li: &[FuncValue]) -> Result<AdvisoryKey> {
    let first = self.int_arg(arg_li, 0, function)?;
    if arg_li.len() >= 2 {
      let second = self.int_arg(arg_li, 1, function)?;
      let left = i32::try_from(first).map_err(|_| Error::InvalidArgument {
        function: String::from(function),
        reason: "first key exceeds int4",
      })?;
      let right = i32::try_from(second).map_err(|_| Error::InvalidArgument {
        function: String::from(function),
        reason: "second key exceeds int4",
      })?;
      return Ok(AdvisoryKey::Pair(left, right));
    }
    Ok(AdvisoryKey::Big(first))
  }

  fn advisory(&self, arg_li: &[FuncValue], xact: bool, blocking: bool) -> Result<FuncValue> {
    let fn_name = match (xact, blocking) {
      (false, true) => "pg_advisory_lock",
      (false, false) => "pg_try_advisory_lock",
      (true, true) => "pg_advisory_xact_lock",
      (true, false) => "pg_try_advisory_xact_lock",
    };
    if arg_li.iter().any(|val| matches!(val, FuncValue::Null)) {
      return Ok(FuncValue::Null);
    }
    let key = self.advisory_key(fn_name, arg_li)?;
    let table = self.advisory_table(fn_name)?;
    let mut state = table.borrow_mut();
    match state.acquire(self.advisory_session(), key, xact, blocking) {
      Ok(granted) => {
        if blocking {
          Ok(FuncValue::Null)
        } else {
          Ok(FuncValue::Bool(granted))
        }
      }
      Err(err @ Error::LockNotAvailable(_)) => {
        *self.ctx.advisory_wait.borrow_mut() = Some(state.notify_for(key));
        Err(err)
      }
      Err(err) => Err(err),
    }
  }

  fn int_arg(&self, arg_li: &[FuncValue], index: usize, function: &str) -> Result<i64> {
    arg_li
      .get(index)
      .and_then(FuncValue::as_i64)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not an integer",
      })
  }

  fn text_arg<'b>(
    &'b self,
    arg_li: &'b [FuncValue],
    index: usize,
    function: &str,
  ) -> Result<&'b str> {
    arg_li
      .get(index)
      .and_then(FuncValue::as_text)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not text",
      })
  }
}

fn oid_to_sql_type(oid: u32) -> SqlType {
  SqlType::from_oid(Oid(oid))
    .or_else(|| SqlType::element_type(Oid(oid)).map(|_| SqlType::AnyArray))
    .unwrap_or(SqlType::Unknown)
}
