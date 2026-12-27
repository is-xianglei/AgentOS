// 在首屏挂载前接收宿主端口，按需调用 SDK 的页面也能完成握手。
import { markApplicationPreviewRendered } from '@agentos/application-runtime'
import { StrictMode, useEffect } from 'react'
import { createRoot } from 'react-dom/client'
import { ScrollArea } from '@/components/ui/scroll-area.tsx'
import { Toaster } from '@/components/ui/toast.tsx'
import { TooltipProvider } from '@/components/ui/tooltip.tsx'
import './index.css'
import App from './App.tsx'

let waitingForPreview = window.parent !== window
const darkMode = window.matchMedia('(prefers-color-scheme: dark)')

// 默认跟随系统。应用自管主题时，设置根节点的 data-theme 并同步 dark 类。
function followSystemTheme() {
  const root = document.documentElement
  if (!root.dataset.theme) root.classList.toggle('dark', darkMode.matches)
}

followSystemTheme()
darkMode.addEventListener('change', followSystemTheme)

function reportPreview(type: 'agentos:preview-ready' | 'agentos:preview-error') {
  if (!waitingForPreview) return
  waitingForPreview = false
  window.removeEventListener('error', previewFailed)
  window.removeEventListener('unhandledrejection', previewFailed)
  window.parent.postMessage({ type }, '*')
}

function previewFailed() {
  reportPreview('agentos:preview-error')
}

if (waitingForPreview) {
  window.addEventListener('error', previewFailed)
  window.addEventListener('unhandledrejection', previewFailed)
}

function Application() {
  useEffect(() => {
    if (!waitingForPreview) return

    // 首屏提交后再通知宿主。挂载异常或 StrictMode 重挂载时取消旧通知。
    const notification = window.setTimeout(() => {
      markApplicationPreviewRendered()
      reportPreview('agentos:preview-ready')
    }, 0)
    return () => window.clearTimeout(notification)
  }, [])

  return (
    <ScrollArea
      className="size-full"
      viewportProps={{ id: 'application-scroll-viewport', role: 'region', 'aria-label': '应用页面' }}
      contentClassName="flow-root min-h-full"
    >
      <App />
    </ScrollArea>
  )
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <TooltipProvider>
      <Toaster>
        <Application />
      </Toaster>
    </TooltipProvider>
  </StrictMode>,
)
