<template>
  <div v-if="!hasData" class="chart-empty text-center text-gray-400 text-xs py-2">
    暂无趋势数据（未采集或已超出保留期）
  </div>
  <VChart v-else ref="chartRef" class="chart" :option="option" :autoresize="true" />
</template>

<script setup lang="ts">
import type { ComposeOption } from 'echarts/core'
import { use } from 'echarts/core'
import { CanvasRenderer } from 'echarts/renderers'
import type { LineSeriesOption } from 'echarts/charts'
import { LineChart } from 'echarts/charts'
import type { DataZoomComponentOption, GridComponentOption, TooltipComponentOption } from 'echarts/components'
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
} from 'echarts/components'
import VChart from 'vue-echarts'

const props = defineProps<{
  data: {
    name: string
    data: any[]
    color: string
  }[] | any[]
  format?: (value: number, precision?: number) => string
}>()

use([
  CanvasRenderer,
  LineChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  DataZoomComponent,
])

type EChartsOption = ComposeOption<
  | TooltipComponentOption
  | DataZoomComponentOption
  | GridComponentOption
  | LineSeriesOption
>

const chartRef = ref<any>()
const hasData = computed(() => {
  const d = Array.isArray(props.data) ? props.data : []
  const first: { data?: unknown[] } | undefined = d[0] as { data?: unknown[] } | undefined
  return (first?.data?.length ?? 0) > 0
})

watch(() => props.data, () => {
  if (Array.isArray(props.data) && props.data[0]?.name) {
    // 多数据序列模式
    chartRef.value?.setOption({
      series: props.data.map(item => ({
        name: item.name,
        data: item.data,
        type: 'line',
        showSymbol: false,
        lineStyle: {
          color: item.color,
        },
        itemStyle: {
          color: item.color,
        },
      })),
    })
  }
  else {
    // 单数据序列模式（保持向后兼容）
    chartRef.value?.setOption({
      series: [{
        data: props.data,
        type: 'line',
        showSymbol: false,
      }],
    })
  }
})

const option: EChartsOption = {
  grid: {
    left: 65, // 增加左侧边距，给刻度值留出足够空间
    right: 20,
    top: 25, // 增加顶部边距，为图例留出空间
    bottom: 40,
  },
  tooltip: {
    trigger: 'axis',
    formatter: (params: any) => {
      if (Array.isArray(params)) {
        const time = formatTime(params[0].value[0])
        const items = params.map((param: any) => {
          const value = props.format
            ? props.format(param.value[1], 1)
            : `${param.value[1]}%`
          return `${param.marker} ${param.seriesName}: ${value}`
        }).join('<br/>')
        return `${time}<br/>${items}`
      }
      return ''
    },
    axisPointer: {
      animation: false,
    },
  },
  legend: {
    show: true,
    top: 0,
    right: 20,
  },
  dataZoom: [
    { type: 'inside', filterMode: 'none' },
    { type: 'slider', height: 14, bottom: 0, filterMode: 'none' },
  ],
  xAxis: {
    type: 'time',
    splitLine: {
      show: false,
    },
    axisLabel: {
      hideOverlap: true,
    },
  },
  yAxis: {
    type: 'value',
    axisLabel: {
      hideOverlap: true,
      showMaxLabel: true,
      formatter: (value: any) => {
        return props.format ? props.format(value, 1) : `${value}%`
      },
    },
  },
  series: Array.isArray(props.data) && props.data[0]?.name
    ? props.data.map(item => ({
      name: item.name,
      data: item.data,
      type: 'line',
      showSymbol: false,
      lineStyle: {
        color: item.color,
      },
      itemStyle: {
        color: item.color,
      },
    }))
    : [{
        data: props.data,
        type: 'line',
        showSymbol: false,
      }],
}

function formatTime(time: number) {
  const date = new Date(time)
  const hours = date.getHours().toString().padStart(2, '0')
  const minutes = date.getMinutes().toString().padStart(2, '0')
  const seconds = date.getSeconds().toString().padStart(2, '0')
  return `${hours}:${minutes}:${seconds}`
}
</script>

<style>
.chart {
  width: 100%;
  height: 100px;
}

.chart-empty {
  width: 100%;
}
</style>
