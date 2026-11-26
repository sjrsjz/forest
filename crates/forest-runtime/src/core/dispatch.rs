use super::*;

impl Core {
    pub(crate) fn permission(
        &self,
        instance: &Instance,
        access: HostAccess<'_>,
    ) -> DispatchResult<ModulePhase> {
        let directory = self.directory.lock().unwrap();
        Self::permission_in(&directory, instance, &access)
    }
    pub(super) fn permission_in(
        directory: &Directory,
        instance: &Instance,
        access: &HostAccess<'_>,
    ) -> DispatchResult<ModulePhase> {
        let slot = directory
            .slots
            .get(&instance.object)
            .ok_or(DispatchError::Interrupted)?;
        let current = slot.state.instance().ok_or(DispatchError::Interrupted)?;
        if current.id != instance.id || instance.force.load(Ordering::Acquire) {
            return Err(DispatchError::Interrupted);
        }
        let phase = slot.state.phase();
        match phase {
            ModulePhase::Creating
                if matches!(access, HostAccess::Communication | HostAccess::Lock) =>
            {
                Err(DispatchError::LifecycleRestricted)
            }
            ModulePhase::Destroying
                if matches!(
                    access,
                    HostAccess::Communication
                        | HostAccess::Network
                        | HostAccess::Wait
                        | HostAccess::Lock
                ) =>
            {
                Err(DispatchError::LifecycleRestricted)
            }
            ModulePhase::Staged | ModulePhase::Releasing | ModulePhase::Failed => {
                Err(DispatchError::Interrupted)
            }
            _ => Ok(phase),
        }
    }
    fn authorize_use(
        instance: Option<&Instance>,
        request: &forest_protocol::service::CallRequest,
        output: &Schema,
    ) -> DispatchResult<()> {
        if let Some(instance) = instance {
            let dependency = instance
                .package
                .manifest
                .uses
                .iter()
                .find(|u| u.object == request.object && u.interface == request.interface)
                .ok_or(DispatchError::Denied)?;
            if !output.subof(&dependency.output) {
                return Err(DispatchError::OutputContract);
            }
            if !request.input.check(&dependency.input, false) {
                return Err(DispatchError::InputContract);
            }
        }
        Ok(())
    }
    fn admit(
        &self,
        context: CallContext,
        instance: Option<&Instance>,
        reply_to: Option<u64>,
        request: forest_protocol::service::CallRequest,
        outcome: Outcome,
    ) -> DispatchResult<Admitted> {
        let mut directory = self.directory.lock().unwrap();
        if let Some(instance) = instance {
            Self::permission_in(&directory, instance, &HostAccess::Communication)?;
        }
        if let Some(native) = directory
            .natives
            .get(&(request.object.clone(), request.interface.clone()))
            .cloned()
        {
            Self::authorize_use(instance, &request, &native.declaration.output)?;
            if !native.access.check(
                &context.caller,
                &native.object,
                &native.declaration.path,
                Access::Call,
            ) {
                return Err(DispatchError::Denied);
            }
            if !request.input.check(&native.declaration.input, false) {
                return Err(DispatchError::InputContract);
            }
            let bytes = abi::encode(&request.input).map_err(|_| DispatchError::FrameTooLarge)?;
            let admission = directory.native_budgets[&request.object].reserve(bytes.len())?;
            let task = self.tasks.track(
                request.object,
                request.interface,
                context.clone(),
                outcome.kind(),
                reply_to,
                TaskPayload::new(bytes, false),
            );
            return Ok(Admitted::Native {
                native,
                context,
                input: request.input,
                outcome,
                task,
                _admission: admission,
            });
        }
        let slot = directory
            .slots
            .get_mut(&request.object)
            .ok_or_else(|| DispatchError::ObjectNotFound(request.object.clone()))?;
        let declaration = slot
            .published
            .provides
            .iter()
            .find(|p| p.path == request.interface)
            .ok_or_else(|| DispatchError::InterfaceNotFound(request.interface.clone()))?;
        Self::authorize_use(instance, &request, &declaration.output)?;
        if !slot.access.calls.check(
            &context.caller,
            &request.object,
            &declaration.path,
            Access::Call,
        ) {
            return Err(DispatchError::Denied);
        }
        if !request.input.check(&declaration.input, false) {
            return Err(DispatchError::InputContract);
        }
        let invocation = Invocation {
            interface: request.interface,
            input: request.input,
            context,
        };
        let bytes = abi::encode(&invocation).map_err(|_| DispatchError::FrameTooLarge)?;
        let admission = slot.budget.reserve(bytes.len())?;
        let accepted = self.wasm_request(
            request.object.clone(),
            Binding::Object,
            invocation,
            bytes,
            admission,
            outcome,
            reply_to,
        );
        if !slot.state.enqueue(accepted) {
            return Err(DispatchError::Unavailable(request.object));
        }
        Ok(Admitted::Wasm)
    }
    pub fn send(
        &self,
        context: CallContext,
        instance: Option<&Instance>,
        request: forest_protocol::service::CallRequest,
    ) -> DispatchResult<()> {
        let admitted = self.admit(context, instance, None, request, Outcome::Send)?;
        if let Admitted::Native {
            native,
            context,
            input,
            outcome,
            task,
            _admission,
        } = admitted
        {
            tokio::spawn(run_native(
                native, context, input, outcome, task, _admission,
            ));
        }
        Ok(())
    }
    pub async fn call(
        self: &Arc<Self>,
        context: CallContext,
        instance: Option<&Instance>,
        reply_to: Option<u64>,
        request: forest_protocol::service::CallRequest,
    ) -> DispatchResult<Value> {
        let (reply, receive) = oneshot::channel();
        let admitted = self.admit(context, instance, reply_to, request, Outcome::Call(reply))?;
        if let Admitted::Native {
            native,
            context,
            input,
            outcome,
            task,
            _admission,
        } = admitted
        {
            tokio::spawn(run_native(
                native, context, input, outcome, task, _admission,
            ));
        }
        receive.await.unwrap_or(Err(DispatchError::HostStopped))
    }
}

impl Core {
    pub(crate) fn lock(
        &self,
        instance: &Arc<Instance>,
        signal: &Arc<crate::ready::TaskSignal>,
        key: Token,
    ) -> u64 {
        let directory = self.directory.lock().unwrap();
        let permission = Self::permission_in(&directory, instance, &HostAccess::Lock).map(|_| ());
        instance.operations.lock(signal, key, permission)
    }

    pub(crate) fn unlock(
        &self,
        instance: &Arc<Instance>,
        signal: &Arc<crate::ready::TaskSignal>,
        key: Token,
    ) -> u64 {
        let directory = self.directory.lock().unwrap();
        let permission = Self::permission_in(&directory, instance, &HostAccess::Lock).map(|_| ());
        instance.operations.unlock(signal, &key, permission)
    }

    pub(crate) fn submit<T: serde::Serialize + Send + 'static>(
        &self,
        instance: &Arc<Instance>,
        signal: &Arc<crate::ready::TaskSignal>,
        access: HostAccess<'_>,
        future: impl Future<Output = DispatchResult<T>> + Send + 'static,
    ) -> u64 {
        let directory = self.directory.lock().unwrap();
        let permission = Self::permission_in(&directory, instance, &access).and_then(|_| {
            if let HostAccess::Configuration(key, operation) = &access {
                Self::config_access_in(&directory, instance, key, *operation)
            } else {
                Ok(())
            }
        });
        instance
            .operations
            .start(signal, access.cancellable(), async move {
                permission?;
                future.await
            })
    }
}

enum Admitted {
    Wasm,
    Native {
        native: Arc<RegisteredNative>,
        context: CallContext,
        input: Value,
        outcome: Outcome,
        task: TaskLease,
        _admission: Admission,
    },
}
async fn run_native(
    native: Arc<RegisteredNative>,
    context: CallContext,
    input: Value,
    outcome: Outcome,
    task: TaskLease,
    admission: Admission,
) {
    task.phase(TaskPhase::Advancing);
    task.log(
        service::LogLevel::Trace,
        format_args!("dispatched (native)"),
    );
    let value = (native.handler)(context, input).await;
    let result = if value.check(&native.declaration.output, false) {
        Ok(value)
    } else {
        Err(DispatchError::OutputContract)
    };
    outcome.settle(task, result);
    drop(admission);
}
