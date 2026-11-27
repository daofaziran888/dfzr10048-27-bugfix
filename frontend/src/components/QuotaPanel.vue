<template>
  <section class="quota-panel" data-testid="quota-panel">
    <header class="quota-head">
      <h3>配额领用与等待</h3>
      <div class="page-actions">
        <label class="quota-field">
          <span>任务编号</span>
          <input v-model="claimTask" data-testid="claim-task" placeholder="如 TRCB-0001" />
        </label>
        <label class="quota-field">
          <span>申请分钟</span>
          <input v-model.number="claimMinutes" data-testid="claim-minutes" type="number" min="1" />
        </label>
        <button class="btn primary" data-testid="claim-submit" type="button" @click="submitClaim">
          尝试领用
        </button>
      </div>
    </header>
    <form class="quota-release" @submit.prevent="submitRelease">
      <span class="quota-subtitle">释放额度回执（迟到/重复上报按回执号只生效一次）</span>
      <label class="quota-field">
        <span>回执号</span>
        <input v-model="releaseReceipt" data-testid="release-receipt" placeholder="如 RCPT-001" />
      </label>
      <label class="quota-field">
        <span>释放分钟</span>
        <input v-model.number="releaseMinutes" data-testid="release-minutes" type="number" min="0" />
      </label>
      <button class="btn" data-testid="release-submit" type="submit">登记回执</button>
    </form>
    <p v-if="message" class="quota-message" data-testid="quota-message">{{ message }}</p>

    <table class="data-table">
      <thead>
        <tr>
          <th>渠道</th><th>引擎</th><th>日配额</th><th>已用</th>
          <th>实际可用分钟</th><th>排队项</th><th>下一项可用</th><th>状态</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="balance in balances" :key="`${balance.channel}-${balance.engine}`">
          <td>{{ balance.channel }}</td>
          <td>{{ balance.engine }}</td>
          <td>{{ balance.daily_limit }}</td>
          <td>{{ balance.used_minutes }}</td>
          <td data-testid="balance-available">{{ balance.available_minutes }}</td>
          <td>{{ balance.queued_count }}</td>
          <td>{{ balance.next_available_minutes }}</td>
          <td>{{ balance.status }}</td>
        </tr>
      </tbody>
    </table>

    <h4 class="quota-subtitle">待领列表</h4>
    <table class="data-table" data-testid="quota-queue">
      <thead>
        <tr>
          <th>顺序</th><th>任务编号</th><th>原申请分钟</th><th>所需分钟</th>
          <th>可用分钟</th><th>状态</th><th>等待/拒绝原因</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="item in queue" :key="item.claim_id" :data-testid="`queue-${item.task_id}`">
          <td>{{ item.position }}</td>
          <td>{{ item.task_id }}</td>
          <td>{{ item.minutes }}</td>
          <td>{{ item.required_minutes }}</td>
          <td>{{ item.available_minutes }}</td>
          <td>{{ item.status }}</td>
          <td class="quota-reason">{{ item.waiting_reason || item.reason }}</td>
        </tr>
        <tr v-if="!queue.length">
          <td colspan="7" class="empty-state">当前没有排队中的领用申请</td>
        </tr>
      </tbody>
    </table>
  </section>
</template>

<script setup lang="ts">
import { onMounted, ref, watch } from 'vue'

import {
  claimQuota,
  loadBalances,
  loadQueue,
  releaseQuota,
  type QuotaBalance,
  type QuotaClaim,
} from '@/api/quota-service'

const props = defineProps<{ channel?: string; engine?: string }>()
const emit = defineEmits<{ (e: 'refresh'): void }>()

const balances = ref<QuotaBalance[]>([])
const queue = ref<QuotaClaim[]>([])
const claimTask = ref('')
const claimMinutes = ref(1)
const releaseReceipt = ref('')
const releaseMinutes = ref(0)
const message = ref('')

async function reload() {
  try {
    balances.value = await loadBalances(props.channel, props.engine)
    queue.value = await loadQueue(props.channel, props.engine)
  } catch (error) {
    message.value = error instanceof Error ? error.message : '配额数据读取失败'
  }
}

async function submitClaim() {
  message.value = ''
  if (!claimTask.value.trim() || !claimMinutes.value) {
    message.value = '请先填写任务编号与申请分钟'
    return
  }
  try {
    const result = await claimQuota({
      task_id: claimTask.value.trim(),
      minutes: Number(claimMinutes.value),
      channel: props.channel,
      engine: props.engine,
    })
    message.value = result.message
    await reload()
    emit('refresh')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '领用失败'
  }
}

watch(() => [props.channel, props.engine], reload)
onMounted(reload)

async function submitRelease() {
  message.value = ''
  if (!releaseReceipt.value.trim()) {
    message.value = '请先填写回执号'
    return
  }
  try {
    const result = await releaseQuota({
      receipt_id: releaseReceipt.value.trim(),
      task_id: releaseReceipt.value.trim(),
      minutes: Number(releaseMinutes.value) || 0,
      channel: props.channel,
      engine: props.engine,
    })
    message.value = result.message
    await reload()
    emit('refresh')
  } catch (error) {
    message.value = error instanceof Error ? error.message : '回执登记失败'
  }
}
</script>
