//! Test-only Wasm fixture exercising SDK and lifecycle contracts.
use forest_protocol::{manifest::callers, service::*, *};
use forest_sdk::{AsSchema, AsValue, CallContext, CreateContext, Handlers, Module, Token, host};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{cell::Cell, rc::Rc};
mod generic;

pub struct Probe {
    object: Token,
    counter: Cell<i64>,
    serial: Cell<bool>,
    sequence: Cell<i64>,
}
#[derive(Clone, Debug, PartialEq, Eq, forest_sdk::DeriveSchema, forest_sdk::DeriveValue)]
pub enum FailureStage {
    None,
    Create,
    Destroy,
}
#[derive(Clone, Debug, PartialEq, Eq, forest_sdk::DeriveSchema, forest_sdk::DeriveValue)]
pub enum PeerConfig {
    None,
    Read(Token),
}

#[derive(Clone, Debug, PartialEq, Eq, forest_sdk::DeriveSchema, forest_sdk::DeriveValue)]
pub enum LifecycleError {
    Host(forest_sdk::HostError),
    CreateRejected { counter: i64 },
    DestroyRejected { counter: i64 },
}
impl From<forest_sdk::HostError> for LifecycleError {
    fn from(error: forest_sdk::HostError) -> Self {
        Self::Host(error)
    }
}
impl Module for Probe {
    type LifecycleError = LifecycleError;
    async fn create(context: CreateContext) -> Result<Self, Self::LifecycleError> {
        assert!(matches!(
            host::lock("/probe/lifecycle".parse().unwrap()).await,
            Err(DispatchError::LifecycleRestricted)
        ));
        let denied: DispatchResult<Result<i64, String>> = host::call(
            "/core/probe".parse().unwrap(),
            "/observe".parse().unwrap(),
            &-999i64,
        )
        .await;
        assert!(matches!(denied, Err(DispatchError::LifecycleRestricted)));
        assert!(matches!(
            host::send(
                "/core/probe".parse().unwrap(),
                "/observe".parse().unwrap(),
                &-999i64
            )
            .await,
            Err(DispatchError::LifecycleRestricted)
        ));
        let counter = host::config_get(context.object.clone(), "/counter".parse().unwrap())
            .await
            .map_err(forest_sdk::HostError::Dispatch)?
            .map_err(forest_sdk::HostError::Service)?;
        let peer: PeerConfig =
            host::config_get(context.object.clone(), "/lifecycle/peer".parse().unwrap())
                .await
                .map_err(forest_sdk::HostError::Dispatch)?
                .map_err(forest_sdk::HostError::Service)?;
        if let PeerConfig::Read(peer) = peer {
            let _: i64 = host::config_get(peer, "/counter".parse().unwrap())
                .await
                .map_err(forest_sdk::HostError::Dispatch)?
                .map_err(forest_sdk::HostError::Service)?;
        }
        let delay: i64 = host::config_get(
            context.object.clone(),
            "/lifecycle/create-delay".parse().unwrap(),
        )
        .await
        .map_err(forest_sdk::HostError::Dispatch)?
        .map_err(forest_sdk::HostError::Service)?;
        if cfg!(feature = "second") && delay > 0 {
            host::sleep(delay)
                .await
                .map_err(forest_sdk::HostError::Dispatch)?;
        }
        let stage: FailureStage = host::config_get(
            context.object.clone(),
            "/lifecycle/failure".parse().unwrap(),
        )
        .await
        .map_err(forest_sdk::HostError::Dispatch)?
        .map_err(forest_sdk::HostError::Service)?;
        if stage == FailureStage::Create {
            return Err(LifecycleError::CreateRejected { counter });
        }
        Ok(Self {
            object: context.object,
            counter: Cell::new(counter),
            serial: Cell::new(false),
            sequence: Cell::new(0),
        })
    }
    fn handlers() -> Handlers<Self> {
        fn policy() -> AccessPolicy {
            callers(vec![SubjectPattern::Path("/user/test".parse().unwrap())])
        }
        Handlers::new()
            .with(
                "/chain".parse().unwrap(),
                callers(vec![
                    SubjectPattern::Path("/user/test".parse().unwrap()),
                    SubjectPattern::Path("/module/**".parse().unwrap()),
                ]),
                Self::chain,
            )
            .with("/echo".parse().unwrap(), policy(), Self::echo)
            .with("/force".parse().unwrap(), policy(), Self::force_delivery)
            .with("/payload".parse().unwrap(), policy(), Self::payload)
            .with("/serial".parse().unwrap(), policy(), Self::serial)
            .with("/serial-alt".parse().unwrap(), policy(), Self::serial)
            .with("/parallel".parse().unwrap(), policy(), Self::parallel)
            .with("/nested".parse().unwrap(), policy(), Self::nested)
            .with("/increment".parse().unwrap(), policy(), Self::increment)
            .with(
                "/implementation".parse().unwrap(),
                policy(),
                Self::implementation,
            )
            .with("/destroyed".parse().unwrap(), policy(), Self::destroyed)
            .with("/trap".parse().unwrap(), policy(), Self::trap)
            .with("/spin".parse().unwrap(), policy(), Self::spin)
            .with("/file".parse().unwrap(), policy(), Self::file)
            .with("/http".parse().unwrap(), policy(), Self::http)
            .with("/http-body".parse().unwrap(), policy(), Self::http_body)
            .with("/ws".parse().unwrap(), policy(), Self::ws)
            .with(
                "/http-deadline".parse().unwrap(),
                policy(),
                Self::http_deadline,
            )
            .with(
                "/entropy-clock".parse().unwrap(),
                policy(),
                Self::entropy_clock,
            )
            .with("/watch".parse().unwrap(), policy(), Self::watch)
            .with("/timer".parse().unwrap(), policy(), Self::timer)
            .with("/publish".parse().unwrap(), policy(), Self::publish)
            .with(
                "/activated".parse().unwrap(),
                callers(vec![SubjectPattern::Path(
                    "/system/lifecycle".parse().unwrap(),
                )]),
                Self::activated,
            )
            .with(
                "/io".parse().unwrap(),
                callers(vec![SubjectPattern::Path("/system/io".parse().unwrap())]),
                Self::io,
            )
            .with(
                "/on-event".parse().unwrap(),
                callers(vec![SubjectPattern::Path("/module/**".parse().unwrap())]),
                Self::on_event,
            )
            .with("/variance".parse().unwrap(), policy(), Self::variance)
            .with(
                "/use-variance".parse().unwrap(),
                policy(),
                Self::use_variance,
            )
            .with(
                "/use-native-variance".parse().unwrap(),
                policy(),
                Self::use_native_variance,
            )
            .with(
                "/atomic-write".parse().unwrap(),
                policy(),
                Self::atomic_write,
            )
    }
    async fn destroy(self: Rc<Self>) -> Result<(), Self::LifecycleError> {
        let denied: DispatchResult<Result<i64, String>> = host::call(
            "/core/probe".parse().unwrap(),
            "/observe".parse().unwrap(),
            &-999i64,
        )
        .await;
        assert!(matches!(denied, Err(DispatchError::LifecycleRestricted)));
        let stage: FailureStage =
            host::config_get(self.object.clone(), "/lifecycle/failure".parse().unwrap())
                .await
                .map_err(forest_sdk::HostError::Dispatch)?
                .map_err(forest_sdk::HostError::Service)?;
        if stage == FailureStage::Destroy {
            return Err(LifecycleError::DestroyRejected {
                counter: self.counter.get(),
            });
        }
        let count: i64 = host::config_get(self.object.clone(), "/destroyed".parse().unwrap())
            .await
            .map_err(forest_sdk::HostError::Dispatch)?
            .map_err(forest_sdk::HostError::Service)?;
        host::config_set(
            self.object.clone(),
            "/destroyed".parse().unwrap(),
            &(count + 1),
        )
        .await
        .map_err(forest_sdk::HostError::Dispatch)?
        .map_err(forest_sdk::HostError::Service)?;
        Ok(())
    }
}
forest_sdk::export_module!(super::Probe);

impl Probe {
    async fn chain(
        self: Rc<Self>,
        _: CallContext,
        (peer, depth): (Token, i64),
    ) -> Result<i64, String> {
        if depth == 0 {
            return Ok(if cfg!(feature = "second") { 2 } else { 1 });
        }
        if depth == 1 {
            Self::observe(501).await?;
        }
        host::call(
            peer,
            "/chain".parse().unwrap(),
            &(self.object.clone(), depth - 1),
        )
        .await
        .map_err(|e| e.to_string())?
    }
    async fn payload(self: Rc<Self>, _: CallContext, bytes: Vec<u8>) -> Result<Vec<u8>, String> {
        // Exercise guest -> host input and host -> guest output as well as the
        // exported result. SQLite remains local to this fixture's private DB.
        let rows = flatten(
            host::sqlite(vec![SqlStatement {
                sql: "SELECT ?".into(),
                parameters: vec![SqlValue::Blob(bytes)],
            }])
            .await,
        )?;
        let SqlValue::Blob(bytes) = rows.into_iter().next().unwrap().rows.remove(0).remove(0)
        else {
            unreachable!("SELECT blob parameter")
        };
        Ok(bytes)
    }
    async fn variance(self: Rc<Self>, _: CallContext, input: i64) -> Result<i32, i32> {
        if input < 0 { Err(9) } else { Ok(7) }
    }
    async fn use_variance(self: Rc<Self>, _: CallContext, input: i32) -> Result<i64, String> {
        Self::variance_call("/module/variance-provider", input).await
    }
    async fn use_native_variance(
        self: Rc<Self>,
        _: CallContext,
        input: i32,
    ) -> Result<i64, String> {
        Self::variance_call("/core/variance", input).await
    }
    async fn variance_call(object: &str, input: i32) -> Result<i64, String> {
        let response: Result<i64, i64> = host::call(
            object.parse().unwrap(),
            "/variance".parse().unwrap(),
            &input,
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(match response {
            Ok(value) => value,
            Err(value) => -value,
        })
    }
    async fn echo(self: Rc<Self>, _: CallContext, input: String) -> Result<String, String> {
        Ok(input)
    }
    async fn observe(value: i64) -> Result<(), String> {
        let response: Result<i64, String> = host::call(
            "/core/probe".parse().unwrap(),
            "/observe".parse().unwrap(),
            &value,
        )
        .await
        .map_err(|e| e.to_string())?;
        response?;
        Ok(())
    }
    async fn serial(self: Rc<Self>, _: CallContext, delay: i64) -> Result<i64, String> {
        let _guard = host::lock("/serial".parse().unwrap())
            .await
            .map_err(|error| error.to_string())?;
        assert!(
            !self.serial.replace(true),
            "host lock allowed overlapping critical sections"
        );
        let value = self.sequence.get() + 1;
        self.sequence.set(value);
        Self::observe(value).await?;
        host::sleep(delay).await.map_err(|e| e.to_string())?;
        Self::observe(-value).await?;
        self.serial.set(false);
        Ok(value)
    }
    async fn parallel(self: Rc<Self>, _: CallContext, delay: i64) -> Result<i64, String> {
        let value = self.sequence.get() + 100;
        self.sequence.set(value);
        Self::observe(value).await?;
        host::sleep(delay).await.map_err(|e| e.to_string())?;
        Self::observe(-value).await?;
        Ok(value)
    }
    async fn nested(self: Rc<Self>, _: CallContext, _: ()) -> Result<i64, String> {
        let mut first = true;
        std::future::poll_fn(move |cx| {
            if first {
                first = false;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        let mut futures = FuturesUnordered::new();
        for delay in [3i64, 7, 1] {
            futures.push(async move {
                host::sleep(delay).await.unwrap();
                delay
            });
        }
        let mut total = 0;
        while let Some(value) = futures.next().await {
            total += value;
        }
        Ok(total)
    }
    async fn increment(self: Rc<Self>, _: CallContext, _: ()) -> Result<i64, String> {
        let _guard = host::lock("/counter".parse().unwrap())
            .await
            .map_err(|error| error.to_string())?;
        let value = self.counter.get() + 1;
        flatten(host::config_set(self.object.clone(), "/counter".parse().unwrap(), &value).await)?;
        self.counter.set(value);
        Ok(value)
    }
    async fn implementation(self: Rc<Self>, _: CallContext, _: ()) -> Result<i64, String> {
        Ok(if cfg!(feature = "second") { 2 } else { 1 })
    }
    async fn destroyed(self: Rc<Self>, _: CallContext, _: ()) -> Result<i64, String> {
        flatten(host::config_get(self.object.clone(), "/destroyed".parse().unwrap()).await)
    }
    async fn trap(self: Rc<Self>, _: CallContext, _: ()) -> Result<(), String> {
        panic!("intentional Wasm trap")
    }
    async fn spin(self: Rc<Self>, _: CallContext, _: ()) -> Result<(), String> {
        Self::observe(999).await?;
        loop {
            std::hint::black_box(1);
        }
    }
    async fn file(self: Rc<Self>, _: CallContext, path: String) -> Result<String, String> {
        flatten(host::file_write(path.clone(), b"managed".to_vec()).await)?;
        let bytes = flatten(host::file_read(path.clone()).await)?;
        flatten(host::file_remove(path).await)?;
        String::from_utf8(bytes).map_err(|e| e.to_string())
    }
    async fn http(self: Rc<Self>, _: CallContext, url: String) -> Result<String, String> {
        let response = flatten(
            host::http_request(HttpRequest {
                timeout_ms: None,
                method: "GET".into(),
                url,
                headers: vec![],
                body: vec![],
            })
            .await,
        )?;
        Ok(format!(
            "{}:{}",
            response.status,
            String::from_utf8(response.body).map_err(|e| e.to_string())?
        ))
    }
    async fn ws(self: Rc<Self>, _: CallContext, url: String) -> Result<String, String> {
        let socket = flatten(
            host::ws_connect(WebSocketRequest {
                timeout_ms: None,
                url,
                headers: vec![],
            })
            .await,
        )?;
        flatten(
            host::ws_send(forest_protocol::service::WebSocketSend {
                handle: socket,
                message: WebSocketMessage::Text("probe".into()),
                timeout_ms: None,
            })
            .await,
        )?;
        let event = flatten(host::ws_receive(socket).await)?;
        flatten(host::ws_close(socket).await)?;
        match event {
            WebSocketEvent::Message(WebSocketMessage::Text(text)) => Ok(text),
            _ => Err("unexpected WS response".into()),
        }
    }
    async fn atomic_write(self: Rc<Self>, _: CallContext, value: i64) -> Result<(), String> {
        let _guard = host::lock("/counter".parse().unwrap())
            .await
            .map_err(|error| error.to_string())?;
        let mut write = Box::pin(host::config_set(
            self.object.clone(),
            "/counter".parse().unwrap(),
            &value,
        ));
        std::future::poll_fn(|cx| {
            let result = std::future::Future::poll(write.as_mut(), cx);
            assert!(result.is_pending(), "test must hold SQLite worker");
            std::task::Poll::Ready(())
        })
        .await;
        Self::observe(700).await?;
        flatten(write.await)
    }
}
fn flatten<T>(result: HostResult<T>) -> Result<T, String> {
    result
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

pub fn manifest(object: Token) -> Manifest {
    let mut configs = ["/counter", "/destroyed", "/lifecycle/create-delay"]
        .map(|key| ConfigDeclaration {
            key: key.parse().unwrap(),
            schema: i64::as_schema(),
            default: 0i64.as_value(),
            access: AccessPolicy {
                readers: vec![SubjectPattern::SelfModule],
                writers: vec![SubjectPattern::SelfModule],
                callers: vec![],
            },
        })
        .to_vec();
    configs.push(ConfigDeclaration {
        key: "/lifecycle/failure".parse().unwrap(),
        schema: FailureStage::as_schema(),
        default: FailureStage::None.as_value(),
        access: AccessPolicy {
            readers: vec![SubjectPattern::SelfModule],
            writers: vec![SubjectPattern::SelfModule],
            callers: vec![],
        },
    });
    configs.push(ConfigDeclaration {
        key: "/lifecycle/peer".parse().unwrap(),
        schema: PeerConfig::as_schema(),
        default: PeerConfig::None.as_value(),
        access: AccessPolicy {
            readers: vec![SubjectPattern::SelfModule],
            writers: vec![SubjectPattern::SelfModule],
            callers: vec![],
        },
    });
    configs.push(ConfigDeclaration {
        key: "/last-event".parse().unwrap(),
        schema: <(Origin, Token, String)>::as_schema(),
        default: (
            Origin::Principal(object.clone()),
            object.clone(),
            String::new(),
        )
            .as_value(),
        access: AccessPolicy {
            readers: vec![SubjectPattern::SelfModule],
            writers: vec![SubjectPattern::SelfModule],
            callers: vec![],
        },
    });
    Manifest {
        events: vec![],
        activated: None,
        package: PackageInfo {
            id: object,
            version: if cfg!(feature = "second") {
                "2".into()
            } else {
                "1".into()
            },
            name: Some("Scheduler test fixture".into()),
            description: None,
            ..Default::default()
        },
        module: "module.wasm".into(),
        lifecycle_error: <Probe as Module>::LifecycleError::as_schema(),
        configs,
        provides: Probe::handlers().declarations(),
        subscriptions: vec![],
        uses: vec![InterfaceUse {
            object: "/core/probe".parse().unwrap(),
            interface: "/observe".parse().unwrap(),
            input: i64::as_schema(),
            output: <Result<i64, String>>::as_schema(),
        }],
    }
}
