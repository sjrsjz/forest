use crate::{Operation, operation::Start};
use forest_protocol::{AsValue, DispatchError, DispatchResult, Token, Value, service::*};
use serde::de::DeserializeOwned;

const QUEUE_RETRY_DELAY_MS: i64 = 50;

pub(crate) mod imports {
    macro_rules! operations {
        ($($name:ident),* $(,)?) => {
            #[cfg(target_arch = "wasm32")]
            #[link(wasm_import_module = "forest_host")]
            unsafe extern "C" { $(pub fn $name(ptr: u32, len: u32) -> u64;)* }
            $(#[cfg(not(target_arch = "wasm32"))]
              pub unsafe extern "C" fn $name(_: u32, _: u32) -> u64 { panic!("guest SDK requires Wasm") })*
        };
    }
    operations!(
        lock,
        unlock,
        call,
        send,
        config_get,
        config_set,
        config_reset,
        http_request,
        ws_connect,
        ws_send,
        ws_receive,
        ws_close,
        file_read,
        file_write,
        file_remove,
        sqlite,
        sleep,
        log,
        now,
        monotonic_now,
        random_bytes,
        emit,
        ws_watch,
        timer_after
    );

    #[cfg(target_arch = "wasm32")]
    #[link(wasm_import_module = "forest_host")]
    unsafe extern "C" {
        pub fn operation_status(id: u64) -> i64;
        pub fn operation_take(id: u64, ptr: u32, len: u32);
        pub fn operation_release(id: u64);
        pub fn task_wake(id: u64);
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn operation_status(_: u64) -> i64 {
        panic!("guest SDK requires Wasm")
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn operation_take(_: u64, _: u32, _: u32) {
        panic!("guest SDK requires Wasm")
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn operation_release(_: u64) {
        panic!("guest SDK requires Wasm")
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub unsafe fn task_wake(_: u64) {
        panic!("guest SDK requires Wasm")
    }
}

/// Milliseconds elapsed since this host process started; never wall-clock time.
pub fn monotonic_now() -> Operation<DispatchResult<u64>> {
    Operation::new(imports::monotonic_now, &())
}

pub fn random_bytes(length: u32) -> Operation<HostResult<Vec<u8>>> {
    Operation::new(imports::random_bytes, &length)
}

pub fn emit<I: AsValue>(
    event: Token,
    input: &I,
    subject: Option<Token>,
) -> Operation<DispatchResult<Vec<EventDelivery>>> {
    Operation::new(
        imports::emit,
        &EmitRequest {
            event,
            input: input.as_value(),
            subject,
        },
    )
}

pub fn ws_watch(handle: u64, interface: Token) -> Operation<HostResult<()>> {
    Operation::new(imports::ws_watch, &WebSocketWatch { handle, interface })
}

pub fn timer_after(delay_ms: u64, interface: Token) -> Operation<HostResult<u64>> {
    Operation::new(
        imports::timer_after,
        &TimerRequest {
            delay_ms,
            interface,
        },
    )
}

/// Acquire a nonrecursive, FIFO lock in this Wasm instance for the current task.
pub async fn lock(key: Token) -> DispatchResult<crate::LockGuard> {
    let task = crate::operation::current().expect("lock outside a guest task");
    let result: DispatchResult<()> = Operation::new(imports::lock, &key).await;
    result?;
    Ok(crate::LockGuard::new(key, task))
}

/// Release only a lock held by the current task. The host completes this import
/// synchronously, so guard destruction does not require another poll.
pub fn unlock(key: Token) -> DispatchResult<()> {
    Operation::new(imports::unlock, &key).immediate()
}

pub async fn call<I: AsValue, O: AsValue>(
    object: Token,
    interface: Token,
    input: &I,
) -> DispatchResult<O> {
    let operation = {
        let request = CallRequest {
            object,
            interface,
            input: input.as_value(),
        };
        Operation::new(imports::call, &request)
    };
    operation.await.and_then(decode_call_output)
}

pub fn send<I: AsValue>(
    object: Token,
    interface: Token,
    input: &I,
) -> Operation<DispatchResult<()>> {
    Operation::new(
        imports::send,
        &CallRequest {
            object,
            interface,
            input: input.as_value(),
        },
    )
}

/// Waits for admission if the destination is full, then awaits the call result.
/// Only `QueueFull` retries. Other dispatch errors and the module result return as usual.
pub async fn call_force<I: AsValue, O: AsValue>(
    object: Token,
    interface: Token,
    input: &I,
) -> DispatchResult<O> {
    retry_queue_full(
        imports::call,
        CallRequest {
            object,
            interface,
            input: input.as_value(),
        },
    )
    .await
    .and_then(decode_call_output)
}

/// Waits for admission if the destination is full. Success confirms admission.
/// Only `QueueFull` retries. Other dispatch errors return immediately.
pub async fn send_force<I: AsValue>(
    object: Token,
    interface: Token,
    input: &I,
) -> DispatchResult<()> {
    retry_queue_full(
        imports::send,
        CallRequest {
            object,
            interface,
            input: input.as_value(),
        },
    )
    .await
}

fn decode_call_output<O: AsValue>(value: Value) -> DispatchResult<O> {
    O::from_value(value).map_err(|_| DispatchError::OutputContract)
}

async fn retry_queue_full<T: DeserializeOwned>(
    start: Start,
    request: CallRequest,
) -> DispatchResult<T> {
    loop {
        match Operation::new(start, &request).await {
            Err(DispatchError::QueueFull) => sleep(QUEUE_RETRY_DELAY_MS).await?,
            result => return result,
        }
    }
}

pub async fn config_get<T: AsValue>(object: Token, key: Token) -> HostResult<T> {
    let result: HostResult<Value> =
        Operation::new(imports::config_get, &ConfigKey { object, key }).await;
    result.map(|value| {
        value.and_then(|value| {
            T::from_value(value).map_err(|e| ServiceError::InvalidInput(e.to_string()))
        })
    })
}

pub fn config_set<T: AsValue>(object: Token, key: Token, value: &T) -> Operation<HostResult<()>> {
    Operation::new(
        imports::config_set,
        &ConfigSet {
            target: ConfigKey { object, key },
            value: value.as_value(),
        },
    )
}
pub fn config_reset(object: Token, key: Token) -> Operation<HostResult<()>> {
    Operation::new(imports::config_reset, &ConfigKey { object, key })
}
pub fn http_request(request: HttpRequest) -> Operation<HostResult<HttpResponse>> {
    Operation::new(imports::http_request, &request)
}
pub fn ws_connect(request: WebSocketRequest) -> Operation<HostResult<u64>> {
    Operation::new(imports::ws_connect, &request)
}
pub fn ws_send(request: WebSocketSend) -> Operation<HostResult<()>> {
    Operation::new(imports::ws_send, &request)
}
pub fn ws_receive(handle: u64) -> Operation<HostResult<WebSocketEvent>> {
    Operation::new(imports::ws_receive, &handle)
}
pub fn ws_close(handle: u64) -> Operation<HostResult<()>> {
    Operation::new(imports::ws_close, &handle)
}
pub fn file_read(path: String) -> Operation<HostResult<Vec<u8>>> {
    Operation::new(imports::file_read, &path)
}
pub fn file_write(path: String, bytes: Vec<u8>) -> Operation<HostResult<()>> {
    Operation::new(imports::file_write, &FileWrite { path, bytes })
}
pub fn file_remove(path: String) -> Operation<HostResult<()>> {
    Operation::new(imports::file_remove, &path)
}
/// Executes the complete list atomically against the executing module's private DB.
/// Each item is exactly one parameterized statement. Transactions never span awaits.
pub fn sqlite(statements: Vec<SqlStatement>) -> Operation<HostResult<Vec<SqlRows>>> {
    Operation::new(imports::sqlite, &statements)
}
pub fn sleep(milliseconds: i64) -> Operation<DispatchResult<()>> {
    Operation::new(imports::sleep, &milliseconds)
}
pub fn now() -> Operation<DispatchResult<i64>> {
    Operation::new(imports::now, &())
}
pub fn log(level: LogLevel, message: impl Into<String>) -> Operation<DispatchResult<()>> {
    Operation::new(
        imports::log,
        &LogRecord {
            level,
            message: message.into(),
        },
    )
}
