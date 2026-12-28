use wasmtime::component::{HasSelf, Linker};

use super::ComponentRunState;

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../wit/fiber-sqlite",
        world: "workflow-sqlite",
        imports: { default: async },
    });
}

use bindings::fiber::sqlite::database::{self, Error, QueryResult, Value};

pub(crate) fn link_workflow_sqlite(linker: &mut Linker<ComponentRunState>) -> wasmtime::Result<()> {
    bindings::WorkflowSqlite::add_to_linker::<_, HasSelf<_>>(linker, |state| state)
}

impl database::Host for ComponentRunState {
    async fn execute(&mut self, sql: String, parameters: Vec<Value>) -> Result<u64, Error> {
        self.database
            .as_ref()
            .ok_or(Error::NotEnabled)?
            .execute(sql, parameters.into_iter().map(Value::into).collect())
            .await
            .map_err(Error::from)
    }

    async fn query(&mut self, sql: String, parameters: Vec<Value>) -> Result<QueryResult, Error> {
        let result = self
            .database
            .as_ref()
            .ok_or(Error::NotEnabled)?
            .query(sql, parameters.into_iter().map(Value::into).collect())
            .await?;
        Ok(QueryResult {
            columns: result.columns,
            rows: result
                .rows
                .into_iter()
                .map(|row| row.into_iter().map(Value::from).collect())
                .collect(),
        })
    }
}

impl From<Value> for fiber_sqlite::Value {
    fn from(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Integer(value) => Self::Integer(value),
            Value::Real(value) => Self::Real(value),
            Value::Text(value) => Self::Text(value),
            Value::Blob(value) => Self::Blob(value),
        }
    }
}

impl From<fiber_sqlite::Value> for Value {
    fn from(value: fiber_sqlite::Value) -> Self {
        match value {
            fiber_sqlite::Value::Null => Self::Null,
            fiber_sqlite::Value::Integer(value) => Self::Integer(value),
            fiber_sqlite::Value::Real(value) => Self::Real(value),
            fiber_sqlite::Value::Text(value) => Self::Text(value),
            fiber_sqlite::Value::Blob(value) => Self::Blob(value),
        }
    }
}

impl From<fiber_sqlite::Error> for Error {
    fn from(error: fiber_sqlite::Error) -> Self {
        match error {
            fiber_sqlite::Error::Denied => Self::Denied,
            fiber_sqlite::Error::InvalidStatement => Self::InvalidStatement,
            fiber_sqlite::Error::Busy => Self::Busy,
            fiber_sqlite::Error::LimitExceeded => Self::LimitExceeded,
            fiber_sqlite::Error::Unavailable => Self::Unavailable,
        }
    }
}
