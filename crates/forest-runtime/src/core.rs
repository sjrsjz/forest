mod api;
pub(crate) mod changes;
mod dispatch;
mod events;
pub(crate) mod inspection;
mod lifecycle;

use crate::{
    Package,
    operations::Operations,
    package::AccessTables,
    ready::Mailbox,
    services::Services,
    tasks::{TaskKind, TaskLease, TaskPayload, TaskPhase, Tasks},
};
use anyhow::{Context, Result, ensure};
use forest_protocol::{abi, *};
use forest_util::acl::{Access, AclEntry, AclTable};
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModulePhase {
    Staged,
    Creating,
    Serving,
    Stopping,
    Destroying,
    Releasing,
    Failed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopMode {
    Drain,
    AtYield,
    Force,
}

pub(crate) enum HostAccess<'a> {
    Communication,
    Configuration(&'a forest_protocol::service::ConfigKey, Access),
    Network,
    File,
    Database,
    Release,
    Wait,
    Lock,
    Basic,
}
impl HostAccess<'_> {
    fn cancellable(&self) -> bool {
        !matches!(self, Self::Configuration(..) | Self::File | Self::Database)
    }
}

#[derive(Clone, Debug)]
pub struct RuntimeOptions {
    pub parallelism: usize,
    pub max_requests: usize,
    pub max_input_bytes: usize,
    pub memory_bytes: usize,
    pub data_directory: PathBuf,
    pub http_proxy: Option<String>,
}
impl Default for RuntimeOptions {
    fn default() -> Self {
        Self {
            parallelism: 2,
            max_requests: 1024,
            max_input_bytes: 64 * 1024 * 1024,
            memory_bytes: 256 * 1024 * 1024,
            data_directory: PathBuf::from("data/modules"),
            http_proxy: None,
        }
    }
}

type NativeFuture = Pin<Box<dyn Future<Output = Value> + Send>>;
pub struct NativeInterface {
    object: Token,
    declaration: InterfaceDeclaration,
    handler: Arc<dyn Fn(CallContext, Value) -> NativeFuture + Send + Sync>,
}
impl NativeInterface {
    pub fn new<I, T, E, F, Fut>(
        object: Token,
        path: Token,
        access: AccessPolicy,
        handler: F,
    ) -> Self
    where
        I: AsSchema + AsValue,
        T: AsSchema + AsValue,
        E: AsSchema + AsValue,
        F: Fn(CallContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        Self {
            object,
            declaration: InterfaceDeclaration {
                path,
                input: I::as_schema(),
                output: <Result<T, E>>::as_schema(),
                access,
            },
            handler: Arc::new(move |context, value| {
                let input = I::from_value(value).expect("validated native input");
                let future = handler(context, input);
                Box::pin(async move { future.await.as_value() })
            }),
        }
    }
}
struct RegisteredNative {
    object: Token,
    declaration: InterfaceDeclaration,
    handler: Arc<dyn Fn(CallContext, Value) -> NativeFuture + Send + Sync>,
    access: AclTable,
}
#[derive(Clone)]
pub struct EventDefinition {
    pub source: Token,
    pub event: Token,
    pub input: Schema,
}

#[derive(Clone)]
pub struct Scheduler {
    pub(crate) core: Arc<Core>,
}
pub(crate) struct Core {
    pub engine: wasmtime::Engine,
    pub options: RuntimeOptions,
    pub services: Services,
    pub logs: crate::LogWriter,
    pub directory: Mutex<Directory>,
    pub tasks: Arc<Tasks>,
    pub run_queue: Arc<crate::fair::RunQueue>,
    next_instance: AtomicU64,
    next_request: AtomicU64,
    pub changed: Arc<Notify>,
    _ticker: EpochTicker,
}
pub(crate) struct Directory {
    pub changes: HashMap<crate::management::RequestId, changes::Change>,
    pub host_config: AclTable,
    pub slots: HashMap<Token, Slot>,
    natives: HashMap<(Token, Token), Arc<RegisteredNative>>,
    native_budgets: HashMap<Token, Arc<Budget>>,
    pub(super) events: HashMap<(Token, Token), EventDefinition>,
}
pub(crate) struct Slot {
    pub published: Arc<Manifest>,
    pub access: Arc<AccessTables>,
    pub budget: Arc<Budget>,
    pub state: State,
}
impl Directory {
    pub fn has_native(&self, object: &Token, interface: &Token) -> bool {
        self.natives
            .contains_key(&(object.clone(), interface.clone()))
    }
}
pub(crate) enum State {
    Staged {
        inbox: Ingress,
        failure: Option<crate::InstanceFailure>,
    },
    Creating {
        instance: Arc<Instance>,
        inbox: Ingress,
    },
    Serving(Live),
    Stopping {
        live: Live,
        mode: StopMode,
        after: After,
    },
    Destroying {
        instance: Arc<Instance>,
        after: After,
    },
    Releasing {
        instance: Arc<Instance>,
        after: After,
        failure: Option<crate::InstanceFailure>,
    },
    Failed(crate::InstanceFailure),
}
pub(crate) struct Live {
    pub instance: Arc<Instance>,
    pub interfaces: HashMap<Token, Inbox>,
}
pub(crate) struct Inbox {
    pub queue: VecDeque<Request>,
    pub output: Schema,
}
pub(crate) enum After {
    Change {
        request: crate::management::RequestId,
        inbox: Ingress,
    },
    Fail(crate::InstanceFailure),
}
pub(crate) enum Ingress {
    Closed,
    Deferred(VecDeque<Request>),
}
impl Ingress {
    pub fn reject(self, error: &DispatchError) {
        if let Self::Deferred(queue) = self {
            for request in queue {
                request.settle(Err(error.clone()));
            }
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::Closed => 0,
            Self::Deferred(queue) => queue.len(),
        }
    }
}

pub(crate) struct Instance {
    pub id: u64,
    pub object: Token,
    pub package: Package,
    pub core: Weak<Core>,
    pub mailbox: Arc<Mailbox>,
    pub operations: Operations,
    pub force: AtomicBool,
}
pub(crate) struct Budget {
    normal: Capacity,
    notifications: Capacity,
    control: Arc<Semaphore>,
    changed: Arc<Notify>,
}
struct Capacity {
    requests: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    max_bytes: usize,
}
pub(crate) struct Admission {
    _charge: Charge,
    // Fields drop in order; notify only after the permits have returned.
    _changed: NotifyReleased,
}
enum Charge {
    Request {
        _request: OwnedSemaphorePermit,
        _bytes: OwnedSemaphorePermit,
    },
    Activation {
        _permit: OwnedSemaphorePermit,
    },
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Binding {
    Object,
    Instance,
}
struct NotifyReleased(Arc<Notify>);
impl Drop for NotifyReleased {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}
pub(crate) struct Request {
    pub binding: Binding,
    pub context: CallContext,
    pub interface: Token,
    pub bytes: TaskPayload,
    pub task: TaskLease,
    pub admission: Admission,
    pub outcome: Outcome,
}
pub(crate) enum Outcome {
    Call(oneshot::Sender<DispatchResult<Value>>),
    Send,
}
pub(crate) struct Started {
    pub request: Request,
    pub output: Schema,
}
impl Request {
    pub fn settle(self, result: DispatchResult<Value>) -> Admission {
        self.outcome.settle(self.task, result);
        self.admission
    }
}
impl Core {
    fn wasm_request(
        &self,
        object: Token,
        binding: Binding,
        invocation: Invocation,
        bytes: Vec<u8>,
        admission: Admission,
        outcome: Outcome,
        reply_to: Option<u64>,
    ) -> Request {
        let bytes = TaskPayload::new(bytes, true);
        let task = self.tasks.track(
            object,
            invocation.interface.clone(),
            invocation.context.clone(),
            outcome.kind(),
            reply_to,
            bytes.clone(),
        );
        Request {
            binding,
            context: invocation.context,
            interface: invocation.interface,
            bytes,
            task,
            admission,
            outcome,
        }
    }
}
impl State {
    fn enqueue(&mut self, request: Request) -> bool {
        let inbox = match self {
            Self::Serving(live) => {
                live.enqueue(request);
                return true;
            }
            Self::Staged { inbox, .. } | Self::Creating { inbox, .. } => inbox,
            Self::Stopping { after, .. }
            | Self::Destroying { after, .. }
            | Self::Releasing { after, .. } => match after {
                After::Change { inbox, .. } => inbox,
                After::Fail(_) => return false,
            },
            Self::Failed(_) => return false,
        };
        let Ingress::Deferred(queue) = inbox else {
            return false;
        };
        request.task.phase(TaskPhase::Deferred);
        queue.push_back(request);
        true
    }
}

impl Outcome {
    fn kind(&self) -> TaskKind {
        match self {
            Self::Call(_) => TaskKind::Call,
            Self::Send => TaskKind::Send,
        }
    }
    pub fn settle(self, task: TaskLease, result: DispatchResult<Value>) {
        task.settled(&result);
        drop(task);
        if let Self::Call(reply) = self {
            let _ = reply.send(result);
        }
    }
}
impl Budget {
    fn new(options: &RuntimeOptions, changed: Arc<Notify>) -> Self {
        Self {
            normal: Capacity::new(options),
            notifications: Capacity::new(options),
            control: Arc::new(Semaphore::new(1)),
            changed,
        }
    }
    fn reserve(&self, bytes: usize) -> DispatchResult<Admission> {
        self.reserve_from(&self.normal, bytes)
    }
    fn reserve_notification(&self, bytes: usize) -> DispatchResult<Admission> {
        self.reserve_from(&self.notifications, bytes)
    }
    fn reserve_from(&self, capacity: &Capacity, bytes: usize) -> DispatchResult<Admission> {
        if bytes > capacity.max_bytes {
            return Err(DispatchError::InputTooLarge {
                max_bytes: capacity.max_bytes as i64,
            });
        }
        let request = capacity
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::QueueFull)?;
        let bytes = capacity
            .bytes
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map_err(|_| DispatchError::QueueFull)?;
        Ok(Admission {
            _charge: Charge::Request {
                _request: request,
                _bytes: bytes,
            },
            _changed: NotifyReleased(self.changed.clone()),
        })
    }
    fn activation(&self) -> Admission {
        Admission {
            _charge: Charge::Activation {
                _permit: self
                    .control
                    .clone()
                    .try_acquire_owned()
                    .expect("one activation per instance"),
            },
            _changed: NotifyReleased(self.changed.clone()),
        }
    }
}
impl Capacity {
    fn new(options: &RuntimeOptions) -> Self {
        Self {
            requests: Arc::new(Semaphore::new(options.max_requests)),
            bytes: Arc::new(Semaphore::new(options.max_input_bytes)),
            max_bytes: options.max_input_bytes,
        }
    }
}
impl State {
    pub fn phase(&self) -> ModulePhase {
        match self {
            Self::Staged { .. } => ModulePhase::Staged,
            Self::Creating { .. } => ModulePhase::Creating,
            Self::Serving(_) => ModulePhase::Serving,
            Self::Stopping { .. } => ModulePhase::Stopping,
            Self::Destroying { .. } => ModulePhase::Destroying,
            Self::Releasing { .. } => ModulePhase::Releasing,
            Self::Failed(_) => ModulePhase::Failed,
        }
    }
    pub fn instance(&self) -> Option<&Arc<Instance>> {
        match self {
            Self::Creating { instance, .. }
            | Self::Destroying { instance, .. }
            | Self::Releasing { instance, .. } => Some(instance),
            Self::Serving(live) | Self::Stopping { live, .. } => Some(&live.instance),
            Self::Staged { .. } | Self::Failed(_) => None,
        }
    }
}

impl Live {
    pub fn new(instance: Arc<Instance>) -> Self {
        let interfaces = instance
            .package
            .manifest
            .provides
            .iter()
            .map(|d| {
                (
                    d.path.clone(),
                    Inbox {
                        queue: VecDeque::new(),
                        output: d.output.clone(),
                    },
                )
            })
            .collect();
        Self {
            instance,
            interfaces,
        }
    }
    pub fn enqueue(&mut self, request: Request) {
        let interface = request.interface.clone();
        let inbox = self
            .interfaces
            .get_mut(&interface)
            .expect("validated interface");
        request.task.phase(TaskPhase::Queued);
        inbox.queue.push_back(request);
        self.instance.mailbox.start(interface);
    }
    pub fn begin(&mut self, interface: &Token) -> Started {
        let inbox = self.interfaces.get_mut(interface).expect("ready interface");
        let request = inbox.queue.pop_front().expect("ready interface queue");
        request.task.phase(TaskPhase::Advancing);
        if !inbox.queue.is_empty() {
            self.instance.mailbox.start(interface.clone());
        }
        Started {
            request,
            output: inbox.output.clone(),
        }
    }
    pub fn pending(&self) -> bool {
        self.interfaces
            .values()
            .any(|inbox| !inbox.queue.is_empty())
    }
    pub fn queued_budget(&self) -> (usize, usize) {
        self.interfaces
            .values()
            .flat_map(|inbox| &inbox.queue)
            .filter(|request| request.binding == Binding::Object)
            .fold((0, 0), |(count, bytes), request| {
                (count + 1, bytes + request.bytes.as_ref().len())
            })
    }
    pub fn take_queued(&mut self) -> VecDeque<Request> {
        self.interfaces
            .values_mut()
            .flat_map(|inbox| inbox.queue.drain(..))
            .inspect(|request| request.task.phase(TaskPhase::Deferred))
            .collect()
    }
    pub fn reject_queued(self, error: &DispatchError) {
        for inbox in self.interfaces.into_values() {
            for request in inbox.queue {
                request.settle(Err(error.clone()));
            }
        }
    }
}
struct EpochTicker {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl EpochTicker {
    fn start(engine: wasmtime::Engine) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let signal = stop.clone();
        let thread = std::thread::Builder::new()
            .name("forest-epoch".into())
            .spawn(move || {
                while !signal.load(Ordering::Acquire) {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    engine.increment_epoch();
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}
impl Drop for EpochTicker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.thread
            .take()
            .unwrap()
            .join()
            .expect("epoch ticker panicked");
    }
}
