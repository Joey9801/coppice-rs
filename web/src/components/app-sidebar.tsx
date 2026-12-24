import { useState } from 'react'
import { Link } from '@tanstack/react-router'
import {
  Boxes,
  Gauge,
  ListTodo,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  ServerCog,
} from 'lucide-react'
import { useTheme } from '@/lib/theme'
import { cn } from '@/lib/utils'

const STORAGE_KEY = 'coppice-sidebar'

const NAV = [
  { to: '/', label: 'Overview', icon: Gauge },
  { to: '/jobs', label: 'Jobs', icon: ListTodo },
  { to: '/entities', label: 'Entities', icon: Network },
  { to: '/nodes', label: 'Nodes', icon: Boxes },
  { to: '/coordinators', label: 'Coordinators', icon: ServerCog },
] as const

const ROW =
  'flex items-center gap-2.5 overflow-hidden rounded-md px-3 py-2 text-sm font-medium whitespace-nowrap text-muted-foreground hover:bg-sidebar-accent hover:text-foreground'

/** Faded, not removed, on the rail: it is still the accessible name there. */
const LABEL =
  'opacity-0 transition-opacity motion-reduce:transition-none @[6rem]/sidebar:opacity-100'

/**
 * The app's navigation: full width, or a rail of icons that widens over the
 * page while hovered or keyboard-focused. Below `lg` it is always the rail;
 * from there up the reader chooses, and the choice is remembered.
 *
 * The outer element reserves the layout width and the inner one is what
 * widens, so opening the rail never reflows the page. Both states share one
 * markup: the rail is exactly as wide as an icon with its padding.
 */
export function AppSidebar() {
  const { theme } = useTheme()
  const [collapsed, setCollapsed] = useState(
    () => localStorage.getItem(STORAGE_KEY) === 'collapsed',
  )
  // Collapsing happens with the pointer (or focus) on the sidebar, which would
  // hold it open; ignore that until it has left once.
  const [settling, setSettling] = useState(false)

  const toggle = () => {
    const next = !collapsed
    localStorage.setItem(STORAGE_KEY, next ? 'collapsed' : 'expanded')
    setCollapsed(next)
    setSettling(next)
  }
  const ToggleIcon = collapsed ? PanelLeftOpen : PanelLeftClose

  return (
    <aside className={cn('relative z-30 w-14 shrink-0', !collapsed && 'lg:w-52')}>
      <div
        onMouseLeave={() => setSettling(false)}
        onBlur={() => setSettling(false)}
        className={cn(
          '@container/sidebar sticky top-0 flex h-dvh w-14 flex-col overflow-x-hidden overflow-y-auto border-r bg-sidebar text-sidebar-foreground transition-[width] duration-150 motion-reduce:transition-none',
          // focus-visible, not focus-within: a clicked link keeps focus and
          // would hold the rail open after the pointer has gone.
          !settling &&
            'hover:w-52 hover:shadow-xl has-focus-visible:w-52 has-focus-visible:shadow-xl',
          !collapsed && 'lg:w-52 lg:shadow-none',
        )}
      >
        <div className="flex h-14 shrink-0 items-center gap-2 overflow-hidden border-b px-4">
          <img
            src={theme === 'dark' ? '/coppice-dark.svg' : '/coppice-light.svg'}
            alt=""
            className="size-6 shrink-0"
          />
          <span className={cn(LABEL, 'text-base font-semibold tracking-tight')}>Coppice</span>
        </div>
        <nav className="flex flex-col gap-1 p-2">
          {NAV.map(({ to, label, icon: Icon }) => (
            <Link
              key={to}
              to={to}
              activeOptions={{ exact: to === '/' }}
              className={ROW}
              activeProps={{ className: 'bg-sidebar-accent text-foreground' }}
            >
              <Icon className="size-4 shrink-0" />
              <span className={LABEL}>{label}</span>
            </Link>
          ))}
        </nav>
        <div className="mt-auto">
          {import.meta.env.VITE_COPPICE_MOCK ? (
            <div className="invisible w-52 p-3 text-[11px] text-muted-foreground @[12rem]/sidebar:visible">
              Demo mode — showing sample data without a live coordinator
            </div>
          ) : null}
          <div className="hidden border-t p-2 lg:block">
            <button type="button" onClick={toggle} className={cn(ROW, 'w-full')}>
              <ToggleIcon className="size-4 shrink-0" />
              <span className={LABEL}>{collapsed ? 'Keep sidebar open' : 'Collapse sidebar'}</span>
            </button>
          </div>
        </div>
      </div>
    </aside>
  )
}
