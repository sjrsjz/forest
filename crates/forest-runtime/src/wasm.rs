use crate::{
    core::{Core, HostAccess, Instance, ModulePhase},
    ready::TaskSignal,
    services::Resources,
};
use anyhow::{Context, Result, ensure};
use forest_protocol::{
    abi::{self, Step},
    service::*,
    *,
};
use forest_util::acl::Access;
use serde::de::DeserializeOwned;
use std::sync::{Arc, atomic::Ordering};
use wasmtime::{Caller, Memory, Store, TypedFunc, UpdateDeadline};

pub(crate) struct Frame {
    pub signal: Arc<TaskSignal>,
    pub context: CallContext,
    pub dispatch: Option<u64>,
}
struct HostState {
    instance: Arc<Instance>,
    resources: Arc<Resources>,
    frame: Frame,
    limits: wasmtime::StoreLimits,
}

pub(crate) struct Wasm {
    run_queue: Arc<crate::fair::RunQueue>,
    store: Store<HostState>,
    memory: Memory,
    alloc: TypedFunc<u32, u32>,
    free: TypedFunc<(u32, u32), ()>,
    create: TypedFunc<(u64, u32, u32), ()>,
    invoke: TypedFunc<(u64, u32, u32), ()>,
    poll: TypedFunc<u64, u64>,
    destroy: TypedFunc<u64, ()>,
}
pub(crate) enum Begin<'a> {
    Create(&'a [u8]),
    Invoke(&'a [u8]),
    Resume,
    Destroy,
}

impl Wasm {
    pub async fn instantiate(
        core: &Core,
        instance: Arc<Instance>,
        resources: Arc<Resources>,
        frame: Frame,
    ) -> Result<Self> {
        let limits = wasmtime::StoreLimitsBuilder::new()
            .memory_size(core.options.memory_bytes)
            .instances(1)
            .memories(1)
            .build();
        let mut store = Store::new(
            &core.engine,
            HostState {
                instance: instance.clone(),
                resources,
                frame,
                limits,
            },
        );
        store.limiter(|state| &mut state.limits);
        store.set_epoch_deadline(1);
        store.epoch_deadline_callback(|context| {
            if context.data().instance.force.load(Ordering::Acquire) {
                return Err(wasmtime::Error::msg("externally interrupted"));
            }
            Ok(UpdateDeadline::Yield(1))
        });
        let linker = imports(&core.engine)?;
        let guest = core
            .run_queue
            .drive(
                instance.id,
                linker.instantiate_async(&mut store, &instance.package.module),
            )
            .await?;
        Ok(Self {
            run_queue: core.run_queue.clone(),
            memory: guest
                .get_memory(&mut store, "memory")
                .context("ABI memory")?,
            alloc: guest.get_typed_func(&mut store, "forest_alloc")?,
            free: guest.get_typed_func(&mut store, "forest_free")?,
            create: guest.get_typed_func(&mut store, "forest_create")?,
            invoke: guest.get_typed_func(&mut store, "forest_invoke")?,
            poll: guest.get_typed_func(&mut store, "forest_poll")?,
            destroy: guest.get_typed_func(&mut store, "forest_destroy")?,
            store,
        })
    }
    fn check_force(&self) -> Result<()> {
        ensure!(
            !self.store.data().instance.force.load(Ordering::Acquire),
            "externally interrupted"
        );
        Ok(())
    }
    pub async fn advance(&mut self, frame: Frame, begin: Begin<'_>) -> Result<Step> {
        let queue = self.run_queue.clone();
        queue
            .drive(
                self.store.data().instance.id,
                self.advance_inner(frame, begin),
            )
            .await
    }
    async fn advance_inner(&mut self, frame: Frame, begin: Begin<'_>) -> Result<Step> {
        self.check_force()?;
        let task = frame.signal.id;
        self.store.data_mut().frame = frame;
        match begin {
            Begin::Create(bytes) | Begin::Invoke(bytes) => {
                let ptr = self
                    .alloc
                    .call_async(&mut self.store, bytes.len() as u32)
                    .await?;
                self.check_force()?;
                self.memory.write(&mut self.store, ptr as usize, bytes)?;
                let function = if matches!(begin, Begin::Create(_)) {
                    &self.create
                } else {
                    &self.invoke
                };
                function
                    .call_async(&mut self.store, (task, ptr, bytes.len() as u32))
                    .await?;
                self.check_force()?;
                self.free
                    .call_async(&mut self.store, (ptr, bytes.len() as u32))
                    .await?;
            }
            Begin::Destroy => {
                self.destroy.call_async(&mut self.store, task).await?;
            }
            Begin::Resume => {}
        }
        self.check_force()?;
        let output = self.poll.call_async(&mut self.store, task).await?;
        self.check_force()?;
        let (ptr, len) = abi::split_buffer(output);
        let bytes = self
            .memory
            .data(&self.store)
            .get(ptr as usize..)
            .and_then(|tail| tail.get(..len as usize))
            .context("ABI output memory range")?;
        let step = abi::decode(bytes)?;
        self.check_force()?;
        self.free.call_async(&mut self.store, (ptr, len)).await?;
        self.check_force()?;
        Ok(step)
    }
}

#[derive(Clone, Copy)]
enum Import {
    Lock,
    Unlock,
    Call,
    Send,
    ConfigGet,
    ConfigSet,
    ConfigReset,
    Http,
    WsConnect,
    WsSend,
    WsReceive,
    WsClose,
    FileRead,
    FileWrite,
    FileRemove,
    Sqlite,
    Sleep,
    Log,
    Now,
    MonotonicNow,
    RandomBytes,
    Emit,
    WsWatch,
    TimerAfter,
}

fn imports(engine: &wasmtime::Engine) -> Result<wasmtime::Linker<HostState>> {
    let mut linker = wasmtime::Linker::new(engine);
    for (name, operation) in [
        ("lock", Import::Lock),
        ("unlock", Import::Unlock),
        ("call", Import::Call),
        ("send", Import::Send),
        ("config_get", Import::ConfigGet),
        ("config_set", Import::ConfigSet),
        ("config_reset", Import::ConfigReset),
        ("http_request", Import::Http),
        ("ws_connect", Import::WsConnect),
        ("ws_send", Import::WsSend),
        ("ws_receive", Import::WsReceive),
        ("ws_close", Import::WsClose),
        ("file_read", Import::FileRead),
        ("file_write", Import::FileWrite),
        ("file_remove", Import::FileRemove),
        ("sqlite", Import::Sqlite),
        ("sleep", Import::Sleep),
        ("log", Import::Log),
        ("now", Import::Now),
        ("monotonic_now", Import::MonotonicNow),
        ("random_bytes", Import::RandomBytes),
        ("emit", Import::Emit),
        ("ws_watch", Import::WsWatch),
        ("timer_after", Import::TimerAfter),
    ] {
        linker.func_wrap(
            "forest_host",
            name,
            move |mut caller: Caller<'_, HostState>, ptr: u32, len: u32| {
                submit(&mut caller, operation, ptr, len).map_err(wasmtime::Error::from_anyhow)
            },
        )?;
    }
    linker.func_wrap(
        "forest_host",
        "operation_status",
        |caller: Caller<'_, HostState>, id: u64| {
            operation_status(caller, id).map_err(wasmtime::Error::from_anyhow)
        },
    )?;
    linker.func_wrap(
        "forest_host",
        "operation_take",
        |caller: Caller<'_, HostState>, id: u64, ptr: u32, len: u32| {
            operation_take(caller, id, ptr, len).map_err(wasmtime::Error::from_anyhow)
        },
    )?;
    linker.func_wrap(
        "forest_host",
        "operation_release",
        |caller: Caller<'_, HostState>, id: u64| {
            operation_release(caller, id).map_err(wasmtime::Error::from_anyhow)
        },
    )?;
    linker.func_wrap(
        "forest_host",
        "task_wake",
        |caller: Caller<'_, HostState>, id: u64| {
            caller.data().instance.mailbox.wake(id);
        },
    )?;
    Ok(linker)
}

fn operation_status(caller: Caller<'_, HostState>, id: u64) -> Result<i64> {
    ensure!(
        !caller.data().instance.force.load(Ordering::Acquire),
        "externally interrupted"
    );
    caller
        .data()
        .instance
        .operations
        .status(caller.data().frame.signal.id, id)
}

fn operation_take(mut caller: Caller<'_, HostState>, id: u64, ptr: u32, len: u32) -> Result<()> {
    ensure!(
        !caller.data().instance.force.load(Ordering::Acquire),
        "externally interrupted"
    );
    let instance = caller.data().instance.clone();
    let task = caller.data().frame.signal.id;
    let memory = caller
        .get_export("memory")
        .and_then(|e| e.into_memory())
        .context("ABI memory")?;
    instance.operations.take(task, id, |bytes| {
        ensure!(
            bytes.len() == len as usize,
            "incorrect operation result buffer length"
        );
        memory.write(&mut caller, ptr as usize, bytes)?;
        Ok(())
    })
}

fn operation_release(caller: Caller<'_, HostState>, id: u64) -> Result<()> {
    let state = caller.data();
    let core = state.instance.core.upgrade().context("host stopped")?;
    let cleanup = core.permission(&state.instance, HostAccess::Release)? == ModulePhase::Destroying;
    state
        .instance
        .operations
        .release(state.frame.signal.id, id, cleanup)
}

fn read<T: DeserializeOwned>(caller: &mut Caller<'_, HostState>, ptr: u32, len: u32) -> Result<T> {
    let memory = caller
        .get_export("memory")
        .and_then(|e| e.into_memory())
        .context("ABI memory")?;
    let bytes = memory
        .data(&*caller)
        .get(ptr as usize..)
        .and_then(|tail| tail.get(..len as usize))
        .context("ABI input memory range")?;
    Ok(abi::decode(bytes)?)
}

fn submit(
    caller: &mut Caller<'_, HostState>,
    operation: Import,
    ptr: u32,
    len: u32,
) -> Result<u64> {
    let core = caller
        .data()
        .instance
        .core
        .upgrade()
        .context("host stopped")?;
    let instance = caller.data().instance.clone();
    let resources = caller.data().resources.clone();
    let signal = caller.data().frame.signal.clone();
    let origin = caller.data().frame.context.origin.clone();
    macro_rules! launch {
        ($access:expr,$future:expr) => {
            core.submit(&instance, &signal, $access, $future)
        };
    }
    Ok(match operation {
        Import::Emit => {
            let request: EmitRequest = read(caller, ptr, len)?;
            let service = core.clone();
            let source = instance.clone();
            launch!(HostAccess::Communication, async move {
                service.emit(&source, origin, request)
            })
        }
        Import::WsWatch => {
            let request: WebSocketWatch = read(caller, ptr, len)?;
            let validation = core.check_callback(&instance, &request.interface);
            let owner = Arc::downgrade(&instance);
            let service = Arc::downgrade(&core);
            launch!(HostAccess::Communication, async move {
                validation?;
                Ok(resources.ws_watch(service, owner, request))
            })
        }
        Import::TimerAfter => {
            let request: TimerRequest = read(caller, ptr, len)?;
            let validation = core.check_callback(&instance, &request.interface);
            let owner = Arc::downgrade(&instance);
            let service = Arc::downgrade(&core);
            launch!(HostAccess::Communication, async move {
                validation?;
                Ok(Ok::<_, ServiceError>(
                    resources.timer_after(service, owner, request),
                ))
            })
        }
        Import::MonotonicNow => {
            let _: () = read(caller, ptr, len)?;
            let service = core.clone();
            launch!(HostAccess::Basic, async move {
                Ok(service.services.monotonic_now())
            })
        }
        Import::RandomBytes => {
            let length: u32 = read(caller, ptr, len)?;
            let limit = core.options.memory_bytes;
            launch!(HostAccess::Basic, async move {
                Ok(if length as usize > limit {
                    Err(ServiceError::InvalidInput(
                        "random output exceeds instance memory limit".into(),
                    ))
                } else {
                    let mut bytes = vec![0; length as usize];
                    getrandom::fill(&mut bytes)
                        .map(|_| bytes)
                        .map_err(|_| ServiceError::RandomUnavailable)
                })
            })
        }
        Import::Lock => core.lock(&instance, &signal, read(caller, ptr, len)?),
        Import::Unlock => core.unlock(&instance, &signal, read(caller, ptr, len)?),
        Import::Call => {
            let input: CallRequest = read(caller, ptr, len)?;
            let reply_to = caller.data().frame.dispatch;
            let service = core.clone();
            let source = instance.clone();
            let context = CallContext {
                origin,
                caller: instance.object.clone(),
            };
            launch!(HostAccess::Communication, async move {
                service.call(context, Some(&source), reply_to, input).await
            })
        }
        Import::Send => {
            let input: CallRequest = read(caller, ptr, len)?;
            let service = core.clone();
            let source = instance.clone();
            let context = CallContext {
                origin,
                caller: instance.object.clone(),
            };
            launch!(HostAccess::Communication, async move {
                service.send(context, Some(&source), input)
            })
        }
        Import::ConfigGet => {
            let input: ConfigKey = read(caller, ptr, len)?;
            let auth = input.clone();
            let service = core.services.config.clone();
            launch!(HostAccess::Configuration(&auth, Access::Read), async move {
                Ok(service
                    .entry(&input.object, &input.key)
                    .await
                    .map(|e| e.value().clone())
                    .map_err(|e| ServiceError::Storage(e.to_string())))
            })
        }
        Import::ConfigSet => {
            let input: ConfigSet = read(caller, ptr, len)?;
            let auth = input.target.clone();
            let service = core.clone();
            launch!(
                HostAccess::Configuration(&auth, Access::Write),
                async move {
                    Ok(service
                        .services
                        .config_set(input)
                        .await
                        .map_err(|e| ServiceError::Storage(e.to_string())))
                }
            )
        }
        Import::ConfigReset => {
            let input: ConfigKey = read(caller, ptr, len)?;
            let auth = input.clone();
            let service = core.services.config.clone();
            launch!(
                HostAccess::Configuration(&auth, Access::Write),
                async move {
                    Ok(service
                        .reset(&input.object, &input.key)
                        .await
                        .map_err(|e| ServiceError::Storage(e.to_string())))
                }
            )
        }
        Import::Http => {
            let input: HttpRequest = read(caller, ptr, len)?;
            let service = core.clone();
            let object = instance.object.clone();
            let task = caller.data().frame.dispatch;
            launch!(HostAccess::Network, async move {
                let started = std::time::Instant::now();
                let result = service.services.http(input).await;
                let (level, outcome) = match &result {
                    Ok(response) => (
                        if response.status < 400 {
                            LogLevel::Trace
                        } else {
                            LogLevel::Debug
                        },
                        format!(
                            "status={} response_bytes={}",
                            response.status,
                            response.body.len()
                        ),
                    ),
                    Err(ServiceError::Timeout) => (LogLevel::Debug, "timed out".into()),
                    Err(ServiceError::InvalidInput(_)) => {
                        (LogLevel::Debug, "invalid request".into())
                    }
                    Err(ServiceError::Transport(_)) => (LogLevel::Debug, "transport failed".into()),
                    Err(_) => (LogLevel::Debug, "host service error".into()),
                };
                let task = task.map_or_else(|| "-".into(), |id| id.to_string());
                service.logs.write(
                    level,
                    object,
                    format!(
                        "task={task} HTTP elapsed_ms={} {outcome}",
                        started.elapsed().as_millis()
                    ),
                );
                Ok(result)
            })
        }
        Import::WsConnect => {
            let input: WebSocketRequest = read(caller, ptr, len)?;
            launch!(HostAccess::Network, async move {
                Ok(resources.ws_connect(input).await)
            })
        }
        Import::WsSend => {
            let input: WebSocketSend = read(caller, ptr, len)?;
            launch!(HostAccess::Network, async move {
                Ok(resources.ws_send(input).await)
            })
        }
        Import::WsReceive => {
            let input: u64 = read(caller, ptr, len)?;
            launch!(HostAccess::Network, async move {
                Ok(resources.ws_receive(input).await)
            })
        }
        Import::WsClose => {
            let input: u64 = read(caller, ptr, len)?;
            launch!(HostAccess::Release, async move {
                Ok(resources.ws_close(input).await)
            })
        }
        Import::FileRead => {
            let input: String = read(caller, ptr, len)?;
            launch!(HostAccess::File, async move {
                Ok(resources.file_read(input).await)
            })
        }
        Import::FileWrite => {
            let input: FileWrite = read(caller, ptr, len)?;
            launch!(HostAccess::File, async move {
                Ok(resources.file_write(input).await)
            })
        }
        Import::FileRemove => {
            let input: String = read(caller, ptr, len)?;
            launch!(HostAccess::File, async move {
                Ok(resources.file_remove(input).await)
            })
        }
        Import::Sqlite => {
            let input: Vec<SqlStatement> = read(caller, ptr, len)?;
            launch!(HostAccess::Database, async move {
                Ok(resources.database.execute(input).await)
            })
        }
        Import::Sleep => {
            let input: i64 = read(caller, ptr, len)?;
            launch!(HostAccess::Wait, async move {
                if input < 0 {
                    return Err(DispatchError::InputContract);
                }
                tokio::time::sleep(std::time::Duration::from_millis(input as u64)).await;
                Ok(())
            })
        }
        Import::Log => {
            let input: LogRecord = read(caller, ptr, len)?;
            let object = instance.object.clone();
            let task = caller.data().frame.dispatch;
            let logs = core.logs.clone();
            launch!(HostAccess::Basic, async move {
                let message = match task {
                    Some(id) => format!("task={id} {}", input.message),
                    None => input.message,
                };
                logs.write(input.level, object, message);
                Ok(())
            })
        }
        Import::Now => {
            let _: () = read(caller, ptr, len)?;
            launch!(HostAccess::Basic, async move {
                Ok(std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .expect("system clock before Unix epoch")
                    .as_millis() as i64)
            })
        }
    })
}
