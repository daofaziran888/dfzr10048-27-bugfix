<template>
  <section class="quota-panel" data-testid="task-claim-panel">
    <header class="quota-head">
      <h3>领用结算核对{{ taskId ? ` · ${taskId}` : '' }}</h3>
      <div class="page-actions">
        <label class="quota-field">
          <span>任务编号</span>
          <input v-model="taskInput" data-testid="task-claim-input" placeholder="如 TRCB-0001" />
        </label>
        <button class="btn" data-testid="task-claim-load" type="button" @click="load(taskInput.trim())">
          查许可与余额
        </button>
        <button class="btn primary" data-testid="task-claim-produce" type="button" :disabled="!taskId" @click="produce">
          提交产出
        </button>
        <button class="btn" data-testid="task-claim-start" type="button" :disabled="!taskId" @click="start">
          实际开工校验
        </button>
        <button class="btn ghost" data-testid="task-claim-abandon" type="button" :disabled="!taskId" @click="abandon">
          放弃领用
        </button>
        <button class="btn ghost" data-testid="task-claim-interrupt" type="button" :disabled="!taskId" @click="interrupt">
          登记等待中断
        </button>
      </div>
    </header>

    <div class="quota-release">
      <label class="quota-field">
        <span>输出文本行数</span>
        <input v-model.number="lineCount" data-testid="produce-lines" type="number" min="0" />
      </label>
      <label class="quota-field">
        <span>平均置信度</span>
        <input v-model.number="avgConfidence" data-testid="produce-confidence" type="number" step="0.01" min="0" max="1" />
      </label>
      <label class="quota-field">
        <span>转写耗时秒</span>
        <input v-model.number="elapsedSeconds" data-testid="produce-elapsed" type="number" min="0" />
      </label>
    </div>

    <p v-if="message" class="quota-message" data-testid="task-claim-message">{{ message }}</p>

    <dl class="claim-detail" v-if="info">
      <div>
        <dt>任务状态</dt>
        <dd data-testid="task-status">{{ info.status ?? '—' }}</dd>
      </div>
      <div>
        <dt>许可状态</dt>
        <dd data-testid="claim-status">{{ info.claim?.status ?? '无许可' }}</dd>
      </div>
      <div>
        <dt>所需分钟</dt>
        <dd data-testid="claim-required">{{ info.required_minutes }}</dd>
      </div>
      <div>
        <dt>已用 / 日配额</dt>
        <dd>{{ info.used_minutes }} / {{ info.daily_limit }}</dd>
      </div>
      <div>
        <dt>下一项实际可用分钟</dt>
        <dd data-testid="claim-next-available">{{ info.next_available_minutes }}</dd>
      </div>
      <div>
        <dt>结算结论</dt>
        <dd data-testid="claim-outcome">{{ info.claim?.outcome || '—' }}</dd>
      </div>
      <div class="claim-reason">
        <dt>等待 / 拒绝原因</dt>
        <dd data-testid="claim-reason">{{ info.reason || '—' }}</dd>
      </div>
    </dl>
    <p v-else class="empty-state">输入任务编号后查看该任务的领用结算结果</p>
  </section>
</template>

<script setup lang="ts">
import { ref } from 'vue'

import {
  abandonTask,
  interruptTask,
  loadTaskClaim,
  produceTask,
  startTask,
  type TaskClaimInfo,
} from '@/api/quota-service'

const emit = defineEmits<{ (e: 'changed'): void }>()

const taskInput = ref('')
const taskId = ref('')
const info = ref<TaskClaimInfo | null>(null)
const message = ref('')
const lineCount = ref(0)
const avgConfidence = ref(0)
const elapsedSeconds = ref(0)

async function load(id: string) {
  if (!id) return
  taskId.value = id
  message.value = ''
  try {
    info.value = await loadTaskClaim(id)
  } catch (error) {
    message.value = error instanceof Error ? error.message : '许可读取失败'
  }
}

async function produce() {
  try {
    const result = await produceTask(
      taskId.value, Number(lineCount.value) || 0,
      Number(avgConfidence.value) || 0, Number(elapsedSeconds.value) || 0)
    message.value = result.message
    await load(taskId.value)
    emit('changed')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '产出提交失败'
  }
}

async function start() {
  try {
    const result = await startTask(taskId.value)
    message.value = result.message
    await load(taskId.value)
    emit('changed')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '开工校验失败'
  }
}

async function interrupt() {
  try {
    const result = await interruptTask(taskId.value, '额度等待中断：请补充释放回执或调整配额')
    message.value = result.message
    await load(taskId.value)
    emit('changed')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '中断登记失败'
  }
}

async function abandon() {
  try {
    const result = await abandonTask(taskId.value)
    message.value = result.message
    await load(taskId.value)
    emit('changed')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '放弃失败'
  }
}

</script>
