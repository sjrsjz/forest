<script setup lang="ts">
import { computed, ref, shallowRef, watch } from 'vue'
import { HttpError, query, request } from '../api'
import { bytes, time } from '../types'
import type { Loadable, TaskPage, TaskPhase, TaskSummary, Timed, ValueTree } from '../types'
import DetailTree from './ValueTree.vue'

const props = defineProps<{ selected: string }>()
const emit = defineEmits<{ expired: [] }>()
const currentOnly = ref(false)
const object = computed(() => (currentOnly.value ? props.selected : ''))
const offset = ref(0)
const page = shallowRef<TaskPage>()
const listError = ref('')
const taskId = ref('')
const detail = shallowRef<Loadable<ValueTree>>({ status: 'idle' })
const active = computed(() => page.value?.tasks.find((task) => task.id === taskId.value))
const phaseLabel: Record<TaskPhase, string> = {
  queued: '待执行',
  deferred: '等待新实例',
  advancing: '推进中',
  waiting: '已挂起',
}

function origin(task: TaskSummary) {
  const source = task.context.origin
  return 'Principal' in source
    ? source.Principal
    : `${source.External.issuer} · ${source.External.subject}`
}

watch(object, () => {
  offset.value = 0
  page.value = undefined
  taskId.value = ''
})
watch(
  [object, offset],
  ([selected, index], _, cleanup) => {
    const controller = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    const params = { offset: String(index), ...(selected ? { object: selected } : {}) }
    async function refresh() {
      try {
        const { data } = await request<Timed<TaskPage>>(query('tasks', params), {
          signal: controller.signal,
        })
        if (controller.signal.aborted) return
        if (data.offset > 0 && data.offset >= data.total) {
          offset.value = Math.floor(Math.max(0, data.total - 1) / data.limit) * data.limit
          return
        }
        page.value = data
        listError.value = ''
      } catch (error) {
        if (controller.signal.aborted) return
        if (error instanceof HttpError && error.status === 401) emit('expired')
        listError.value = error instanceof Error ? error.message : String(error)
      }
      if (!controller.signal.aborted) timer = setTimeout(refresh, 1000)
    }
    void refresh()
    cleanup(() => {
      clearTimeout(timer)
      controller.abort()
    })
  },
  { immediate: true },
)

watch(taskId, async (id, _, cleanup) => {
  if (!id) {
    detail.value = { status: 'idle' }
    return
  }
  const controller = new AbortController()
  cleanup(() => controller.abort())
  detail.value = { status: 'loading' }
  try {
    const value = await request<ValueTree>(`/api/inspect/tasks/${id}`, {
      signal: controller.signal,
    })
    if (!controller.signal.aborted) detail.value = { status: 'ready', value }
  } catch (error) {
    if (controller.signal.aborted) return
    if (error instanceof HttpError && error.status === 401) emit('expired')
    const message =
      error instanceof HttpError && error.status === 404
        ? '该任务已离开调度器。'
        : error instanceof Error
          ? error.message
          : String(error)
    detail.value = { status: 'error', message }
  }
})
</script>

<template>
  <section class="task-panel">
    <div class="task-toolbar">
      <strong>{{ page ? `${page.total} 个在途任务` : '在途任务' }}</strong>
      <label>
        <input v-model="currentOnly" type="checkbox" />
        仅当前目标
      </label>
      <div v-if="page && page.total > page.limit" class="task-pager">
        <button :disabled="!page.offset" @click="offset = page.offset - page.limit">上一页</button>
        <span>{{ page.offset + 1 }}–{{ page.offset + page.tasks.length }}</span>
        <button
          :disabled="page.offset + page.limit >= page.total"
          @click="offset = page.offset + page.limit"
        >
          下一页
        </button>
      </div>
    </div>
    <p v-if="listError" class="inset" role="alert">{{ listError }}</p>
    <div class="task-list scroll-area">
      <table v-if="page?.tasks.length" class="task-table">
        <thead>
          <tr>
            <th>任务</th>
            <th>目标接口</th>
            <th>调用方</th>
            <th>状态</th>
            <th>输入</th>
            <th>接纳时间</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="task in page.tasks" :key="task.id" :class="{ chosen: taskId === task.id }">
            <td>
              <button @click="taskId = task.id">#{{ task.id }}</button>
              <small>{{ task.kind }}</small>
            </td>
            <td>
              <code>{{ task.object }}</code>
              <code>{{ task.interface }}</code>
            </td>
            <td>
              <code :title="origin(task)">{{ task.context.caller }}</code>
              <button v-if="task.reply_to" class="task-parent" @click="taskId = task.reply_to">
                发起任务 #{{ task.reply_to }}
              </button>
            </td>
            <td>{{ phaseLabel[task.phase] }}</td>
            <td>{{ bytes(task.input_bytes) }}</td>
            <td>
              <time>{{ time(task.admitted_at_ms) }}</time>
            </td>
          </tr>
        </tbody>
      </table>
      <p v-else-if="!listError" class="muted inset">
        {{ page ? '暂无在途任务。' : '正在读取任务…' }}
      </p>
    </div>
    <section v-if="taskId" class="task-detail">
      <header class="task-toolbar">
        <strong>#{{ taskId }} 输入</strong>
        <code v-if="active">{{ active.object }} {{ active.interface }}</code>
        <a v-if="detail.status === 'ready'" :href="`/api/inspect/tasks/${taskId}/input`" download>
          下载完整输入帧
        </a>
        <button @click="taskId = ''">关闭</button>
      </header>
      <div class="task-preview scroll-area">
        <p v-if="detail.status === 'loading'" class="muted">正在读取负载…</p>
        <p v-else-if="detail.status === 'error'" role="alert">{{ detail.message }}</p>
        <DetailTree v-else-if="detail.status === 'ready'" :value="detail.value" />
      </div>
    </section>
  </section>
</template>

<style scoped>
.task-panel,
.task-detail {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-height: 0;
  min-width: 0;
}
.task-toolbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  padding: 12px 20px;
  border-bottom: 1px solid var(--line);
}
.task-toolbar label,
.task-pager {
  display: flex;
  align-items: center;
  gap: 8px;
}
.task-pager,
.task-toolbar a {
  margin-left: auto;
}
.task-list {
  overflow: auto;
  min-height: 0;
}
.task-table {
  width: 100%;
  border-collapse: collapse;
  text-align: left;
}
.task-table th,
.task-table td {
  padding: 8px 14px;
  border-bottom: 1px solid var(--line);
}
.task-table th {
  white-space: nowrap;
}
.task-table td code {
  display: block;
  overflow-wrap: anywhere;
}
.task-table td:is(:first-child, :nth-child(n + 4)) {
  white-space: nowrap;
}
.task-table small {
  color: var(--muted);
}
.task-table .task-parent {
  font-size: 0.78em;
  padding: 3px 6px;
}
.task-table tr.chosen {
  background: color-mix(in srgb, currentColor 7%, transparent);
}
.task-detail {
  border-top: 1px solid var(--line);
  min-height: 170px;
}
.task-preview {
  min-height: 0;
  overflow: auto;
  padding: 12px 20px;
}
</style>
