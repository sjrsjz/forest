//! Host inspection of admitted invocations. A lease follows the request until settlement.
use crate::LogWriter;
use forest_protocol::{
    CallContext, DispatchError, DispatchResult, Invocation, Token, Value, abi, service::LogLevel,
};
use forest_serde::adt::VariantPayloadValue;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fmt::Arguments,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    Queued,
    Deferred,
    Advancing,
    Waiting,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Call,
    Send,
}

#[derive(Clone, Debug, Serialize)]
pub struct TaskSummary {
    pub id: String,
    pub object: Token,
    pub interface: Token,
    pub context: CallContext,
    pub kind: TaskKind,
    pub phase: TaskPhase,
    pub reply_to: Option<String>,
    pub admitted_at_ms: u64,
    pub input_bytes: usize,
}

#[derive(Debug, Serialize)]
pub struct TaskPage {
    pub total: usize,
    pub offset: usize,
    pub limit: usize,
    pub tasks: Vec<TaskSummary>,
}

#[derive(Clone)]
pub struct TaskPayload {
    bytes: Arc<Vec<u8>>,
    invocation: bool,
}

impl TaskPayload {
    pub(crate) fn new(bytes: Vec<u8>, invocation: bool) -> Self {
        Self {
            bytes: Arc::new(bytes),
            invocation,
        }
    }

    pub fn is_invocation(&self) -> bool {
        self.invocation
    }

    pub fn decode(&self) -> anyhow::Result<Value> {
        if self.invocation {
            Ok(abi::decode::<Invocation>(self.as_ref())?.input)
        } else {
            Ok(abi::decode(self.as_ref())?)
        }
    }
}

impl AsRef<[u8]> for TaskPayload {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

struct Entry {
    summary: TaskSummary,
    payload: TaskPayload,
    admitted: Instant,
}

pub(crate) struct Tasks {
    registry: Mutex<Registry>,
    logs: LogWriter,
}

#[derive(Default)]
struct Registry {
    next: u64,
    active: BTreeMap<u64, Entry>,
}

pub(crate) struct TaskLease {
    pub id: u64,
    tasks: Arc<Tasks>,
}

impl Tasks {
    pub fn new(logs: LogWriter) -> Self {
        Self {
            registry: Mutex::default(),
            logs,
        }
    }

    pub fn track(
        self: &Arc<Self>,
        object: Token,
        interface: Token,
        context: CallContext,
        kind: TaskKind,
        reply_to: Option<u64>,
        payload: TaskPayload,
    ) -> TaskLease {
        let mut registry = self.registry.lock().unwrap();
        registry.next = registry.next.checked_add(1).expect("task ID exhausted");
        let id = registry.next;
        let admitted_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        registry.active.insert(
            id,
            Entry {
                summary: TaskSummary {
                    id: id.to_string(),
                    object,
                    interface,
                    context,
                    kind,
                    phase: TaskPhase::Queued,
                    reply_to: reply_to.map(|parent| parent.to_string()),
                    admitted_at_ms,
                    input_bytes: payload.as_ref().len(),
                },
                payload,
                admitted: Instant::now(),
            },
        );
        TaskLease {
            id,
            tasks: self.clone(),
        }
    }

    pub fn page(&self, object: Option<&Token>, offset: usize, limit: usize) -> TaskPage {
        let registry = self.registry.lock().unwrap();
        let matching = registry
            .active
            .values()
            .filter(|entry| object.is_none_or(|object| &entry.summary.object == object));
        TaskPage {
            total: matching.clone().count(),
            offset,
            limit,
            tasks: matching
                .skip(offset)
                .take(limit)
                .map(|entry| entry.summary.clone())
                .collect(),
        }
    }

    pub fn payload(&self, id: u64) -> Option<TaskPayload> {
        self.registry
            .lock()
            .unwrap()
            .active
            .get(&id)
            .map(|entry| entry.payload.clone())
    }
}

impl TaskLease {
    pub fn phase(&self, phase: TaskPhase) {
        self.tasks
            .registry
            .lock()
            .unwrap()
            .active
            .get_mut(&self.id)
            .unwrap()
            .summary
            .phase = phase;
    }

    pub fn log(&self, level: LogLevel, event: Arguments<'_>) {
        let (object, message) = {
            let registry = self.tasks.registry.lock().unwrap();
            let entry = &registry.active[&self.id];
            let task = &entry.summary;
            (
                task.object.clone(),
                format!(
                    "task={} {:?} {} caller={} reply_to={} elapsed_ms={} {event}",
                    self.id,
                    task.kind,
                    task.interface,
                    task.context.caller,
                    task.reply_to.as_deref().unwrap_or("-"),
                    entry.admitted.elapsed().as_millis()
                ),
            )
        };
        self.tasks.logs.write(level, object, message);
    }

    pub fn settled(&self, result: &DispatchResult<Value>) {
        match result {
            Err(DispatchError::Interrupted) => {
                self.log(LogLevel::Trace, format_args!("interrupted"))
            }
            Err(DispatchError::ExecutionFailed(_)) => self.log(
                LogLevel::Warn,
                format_args!("dispatch error: instance execution failed"),
            ),
            Err(error) => self.log(LogLevel::Warn, format_args!("dispatch error: {error}")),
            Ok(Value::Variant(tag, payload)) if tag.as_str() == "Err" => {
                let mut kind = String::from("Err");
                let mut payload = payload;
                for _ in 0..3 {
                    let VariantPayloadValue::Unnamed(fields) = payload else {
                        break;
                    };
                    let [Value::Variant(tag, inner)] = fields.as_slice() else {
                        break;
                    };
                    kind.push('.');
                    kind.push_str(tag.as_str());
                    payload = inner;
                }
                self.log(LogLevel::Warn, format_args!("module error: {kind}"));
            }
            Ok(_) => self.log(LogLevel::Trace, format_args!("completed")),
        }
    }
}

impl Drop for TaskLease {
    fn drop(&mut self) {
        self.tasks.registry.lock().unwrap().active.remove(&self.id);
    }
}
