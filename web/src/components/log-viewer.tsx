import {
  Fragment,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react'
import { Clock, Maximize2, Minimize2, Pause, Play, WrapText, type LucideIcon } from 'lucide-react'
import type { LogController } from '@/api/log-controller'
import type { LogEntry, LogLevel } from '@/api/types'
import { ANSI_RESET, parseAnsi, type AnsiRun, type AnsiState } from '@/lib/ansi'
import { formatTimeOfDay, shortId } from '@/lib/format'
import { cn } from '@/lib/utils'
import { AnsiText } from './ansi-text'
import { Button } from './ui/button'
import { Select } from './ui/select'

export interface LogViewerProps {
  controller: LogController
  /** Heading in the toolbar, and the maximized dialog's title. */
  title?: ReactNode
  structured?: boolean
  emptyText?: string
  className?: string
}
const severity: Record<LogLevel, number> = { trace: 0, debug: 1, info: 2, warn: 3, error: 4 }

/**
 * Each entry's message as styled runs. An entry is a chunk of a job's output,
 * not a line, so a style (or an escape sequence) can start in one and finish in
 * a later one of the same stream. Infrastructure logs are separate records.
 */
function styledOutput(entries: LogEntry[]): Map<LogEntry, AnsiRun[]> {
  const output = new Map<LogEntry, AnsiRun[]>()
  const states = new Map<string, AnsiState>()
  for (const entry of entries) {
    const source = entry.stream && `${entry.attempt}:${entry.stream}`
    const { runs, state } = parseAnsi(entry.message, source ? states.get(source) : undefined)
    output.set(entry, runs)
    // The reset may be in the part of a truncated entry that was dropped.
    if (source) states.set(source, entry.truncated ? ANSI_RESET : state)
  }
  return output
}

/**
 * A log panel: toolbar, output, status line, in one frame. Presentation only:
 * fetching and directional history belong to the controller.
 *
 * While lines can still arrive the output has a fixed height and scrolls, so
 * they never move the page around it. A finished source shrinks to fit.
 */
export function LogViewer({
  controller,
  title,
  structured = false,
  emptyText = 'No log entries.',
  className,
}: LogViewerProps) {
  const [timestamps, setTimestamps] = useState(true)
  const [level, setLevel] = useState<LogLevel>('info')
  const [wrap, setWrap] = useState(true)
  const [maximized, setMaximized] = useState(false)
  const viewport = useRef<HTMLDivElement>(null)
  const dialog = useRef<HTMLDialogElement>(null)
  const maximize = useRef<HTMLButtonElement>(null)
  const following = useRef(true)
  const anchor = useRef<{ height: number; top: number } | null>(null)
  const lastWindow = useRef('')
  const scrollTop = useRef(0)
  const all = controller.data.unsupported ? [] : controller.data.entries
  const visible = structured
    ? all.filter((entry) => entry.level && severity[entry.level] >= severity[level])
    : all
  const busy = controller.loading
  const { data } = controller
  const output = useMemo(() => styledOutput(data.unsupported ? [] : data.entries), [data])
  const unsupported = data.unsupported
  const windowKey = `${controller.mode}:${controller.limit}`

  useLayoutEffect(() => {
    if (data.unsupported) return
    const element = viewport.current
    if (!element) return
    if (lastWindow.current !== windowKey) {
      following.current = controller.mode !== 'head'
      lastWindow.current = windowKey
      anchor.current = null
    }
    if (anchor.current && !busy) {
      element.scrollTop = anchor.current.top + element.scrollHeight - anchor.current.height
      anchor.current = null
    } else if (following.current && controller.playing && controller.mode !== 'head') {
      element.scrollTop = element.scrollHeight
    }
  }, [data, busy, controller.playing, controller.mode, windowKey])

  useEffect(() => {
    if (maximized) dialog.current?.showModal()
    if (viewport.current) viewport.current.scrollTop = scrollTop.current
    if (!maximized) return
    // A modal dialog blocks clicks on the page behind it, but not scrolling.
    const overflow = document.documentElement.style.overflow
    document.documentElement.style.overflow = 'hidden'
    return () => {
      document.documentElement.style.overflow = overflow
    }
  }, [maximized])

  const toggleMaximize = () => {
    scrollTop.current = viewport.current?.scrollTop ?? 0
    setMaximized((value) => !value)
  }
  const restore = () => {
    scrollTop.current = viewport.current?.scrollTop ?? 0
    setMaximized(false)
    requestAnimationFrame(() => maximize.current?.focus())
  }
  const older = () => {
    const element = viewport.current
    if (element) anchor.current = { height: element.scrollHeight, top: element.scrollTop }
    following.current = false
    void controller.loadOlder()
  }
  // While following a live tail, new output arrives by itself; the manual
  // button is for a reader who has paused or is walking forward from the head.
  const followingTail =
    !unsupported && data.live && controller.playing && controller.mode === 'tail'
  const attempts = new Set(visible.map((entry) => entry.attempt))
  // A source that answered in full needs no line; one that did not explains a gap.
  const gaps = unsupported
    ? []
    : data.sources.filter((source) => source.availability !== 'available' || source.truncated)

  const content = (
    <section
      aria-label="Log viewer"
      className={cn(
        'flex min-w-0 flex-col overflow-hidden rounded-lg border text-xs',
        className,
        maximized && 'h-full rounded-none border-0 bg-card shadow-none',
      )}
    >
      <div className="flex shrink-0 flex-wrap items-center gap-x-3 gap-y-2 border-b px-4 py-2">
        {title ? <h2 className="text-sm font-semibold tracking-tight">{title}</h2> : null}
        {unsupported ? null : (
          <LogStatus busy={busy} live={data.live} playing={controller.playing} />
        )}
        <div className="ml-auto flex flex-wrap items-center gap-2">
          {structured && (
            <Select
              aria-label="Verbosity"
              title="Least severe level to show"
              className="h-7 text-xs"
              disabled={unsupported}
              value={level}
              onChange={(event) => setLevel(event.target.value as LogLevel)}
            >
              <option value="warn">Warn + error</option>
              <option value="info">Info and above</option>
              <option value="debug">Debug and above</option>
            </Select>
          )}
          <div
            role="group"
            aria-label="Read from"
            className="inline-flex h-7 items-center rounded-md bg-muted p-0.5"
          >
            {(['head', 'tail'] as const).map((mode) => (
              <button
                key={mode}
                type="button"
                title={mode === 'head' ? 'Read from the start' : 'Follow the latest output'}
                disabled={unsupported || busy}
                aria-pressed={controller.mode === mode}
                onClick={() => {
                  if (controller.mode === mode) return
                  following.current = mode === 'tail'
                  controller.setMode(mode)
                }}
                className={cn(
                  'h-6 rounded px-2.5 font-medium text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50',
                  controller.mode === mode && 'bg-background text-foreground shadow-sm',
                )}
              >
                {mode === 'head' ? 'Head' : 'Tail'}
              </button>
            ))}
          </div>
          <Select
            aria-label="Entries per page"
            title="Job output is paged in captured chunks; a chunk may contain multiple lines."
            className="h-7 text-xs"
            disabled={unsupported || busy}
            value={controller.limit}
            onChange={(event) => controller.setLimit(Number(event.target.value))}
          >
            {[50, 100, 200, 500, 1000].map((n) => (
              <option key={n} value={n}>
                {n} entries
              </option>
            ))}
          </Select>
          <div className="flex items-center gap-0.5">
            <ToolButton
              icon={controller.playing ? Pause : Play}
              label={controller.playing ? 'Pause log updates' : 'Resume log updates'}
              disabled={unsupported || !controller.hasNewer}
              onClick={controller.togglePlaying}
            />
            <ToolButton
              icon={Clock}
              label="Timestamps"
              pressed={timestamps}
              onClick={() => setTimestamps((value) => !value)}
            />
            <ToolButton
              icon={WrapText}
              label="Wrap long lines"
              pressed={wrap}
              onClick={() => setWrap((value) => !value)}
            />
            <ToolButton
              ref={maximize}
              icon={maximized ? Minimize2 : Maximize2}
              label={maximized ? 'Restore log viewer' : 'Maximize log viewer'}
              onClick={maximized ? restore : toggleMaximize}
            />
          </div>
        </div>
      </div>
      {unsupported ? (
        <p role="status" className="px-4 py-10 text-center text-muted-foreground">
          Log collection is not available for this source.
        </p>
      ) : (
        <>
          <div
            ref={viewport}
            tabIndex={0}
            aria-label="Log output"
            className={cn(
              'overflow-auto px-4 py-2 font-mono leading-relaxed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring',
              maximized ? 'min-h-0 flex-1' : busy || data.live ? 'h-96' : 'max-h-96 min-h-24',
            )}
            onScroll={(event) => {
              const element = event.currentTarget
              following.current =
                element.scrollHeight - element.scrollTop - element.clientHeight < 24
            }}
          >
            {controller.hasOlder ? (
              <LoadButton disabled={busy} onClick={older}>
                Load older lines
              </LoadButton>
            ) : visible.length > 0 ? (
              <Boundary>Start of available history</Boundary>
            ) : null}
            {visible.length === 0 && !busy && (
              <p className="py-6 text-center text-muted-foreground">
                {all.length ? 'No entries match this verbosity.' : emptyText}
              </p>
            )}
            <ul className={cn('space-y-0.5', !wrap && 'w-max min-w-full')}>
              {visible.map((entry, i) => (
                <Fragment key={entry.id}>
                  {attempts.size > 1 &&
                  entry.attempt &&
                  entry.attempt !== visible[i - 1]?.attempt ? (
                    <li>
                      <Boundary title={entry.attempt}>{shortId(entry.attempt)}</Boundary>
                    </li>
                  ) : null}
                  <li
                    className={cn(
                      '-mx-4 flex gap-x-3 px-4 hover:bg-muted/50',
                      wrap && 'flex-wrap sm:flex-nowrap',
                    )}
                  >
                    {timestamps && (
                      <span className="shrink-0 text-muted-foreground select-none" title={entry.at}>
                        {formatTimeOfDay(new Date(entry.at))}
                      </span>
                    )}
                    {structured && entry.level && (
                      <span
                        className={cn(
                          'w-10 shrink-0 uppercase text-muted-foreground',
                          entry.level === 'warn' && 'text-amber-600 dark:text-amber-400',
                          entry.level === 'error' && 'text-destructive',
                        )}
                      >
                        {entry.level}
                      </span>
                    )}
                    <span
                      className={cn(
                        'max-w-40 shrink-0 truncate text-muted-foreground select-none',
                        structured && 'sm:w-32',
                        entry.stream === 'stderr' && 'text-amber-600 dark:text-amber-400',
                      )}
                      title={entry.attempt ?? entry.target}
                    >
                      {entry.stream ?? entry.target}
                    </span>
                    <span
                      className={
                        wrap
                          ? 'w-full min-w-0 whitespace-pre-wrap break-words sm:w-auto sm:flex-1'
                          : 'whitespace-pre'
                      }
                    >
                      <AnsiText runs={output.get(entry) ?? []} />
                      {entry.truncated && <em> [output truncated]</em>}
                    </span>
                  </li>
                </Fragment>
              ))}
            </ul>
            {controller.hasNewer ? (
              followingTail ? null : (
                <LoadButton disabled={busy} onClick={() => void controller.loadNewer()}>
                  Load newer lines
                </LoadButton>
              )
            ) : visible.length > 0 ? (
              <Boundary>End of available output</Boundary>
            ) : null}
          </div>
          {controller.error || gaps.length > 0 ? (
            <div className="shrink-0 space-y-1 border-t px-4 py-2 text-muted-foreground">
              {controller.error && (
                <p role="alert" className="flex flex-wrap items-center gap-2 text-destructive">
                  {controller.error}
                  <Button
                    variant="outline"
                    size="sm"
                    className="h-7 text-foreground"
                    disabled={busy}
                    onClick={() => void controller.retry()}
                  >
                    Retry
                  </Button>
                </p>
              )}
              {gaps.map((source) => (
                <p key={source.attempt} title={source.attempt}>
                  {shortId(source.attempt)} · {source.availability.replaceAll('_', ' ')}
                  {source.truncated ? ' · older output expired' : ''}
                  {source.reason ? ` · ${source.reason}` : ''}
                </p>
              ))}
            </div>
          ) : null}
        </>
      )}
    </section>
  )
  return maximized ? (
    <>
      {/* Holds the panel's place, so the page behind the dialog stays put. */}
      <div aria-hidden className="h-[27rem] rounded-lg border border-dashed" />
      <dialog
        ref={dialog}
        aria-label="Maximized log viewer"
        className="m-auto h-[92dvh] max-h-none w-[96vw] max-w-none overflow-hidden rounded-xl border bg-card p-0 text-foreground shadow-2xl backdrop:bg-black/60"
        onCancel={(event) => {
          event.preventDefault()
          restore()
        }}
        // The content covers the dialog's box, so a click that lands on the
        // dialog element itself is one on its backdrop.
        onClick={(event) => {
          if (event.target === event.currentTarget) restore()
        }}
      >
        {content}
      </dialog>
    </>
  ) : (
    content
  )
}

function LogStatus({ busy, live, playing }: { busy: boolean; live: boolean; playing: boolean }) {
  const text = busy ? 'Loading logs…' : live ? (playing ? 'Active' : 'Paused') : 'Source finished'
  return (
    <p
      role="status"
      title={live && playing ? 'Checking for new output every 2 seconds' : undefined}
      className="inline-flex items-center gap-1.5 text-muted-foreground"
    >
      <span
        aria-hidden
        className={cn(
          'size-1.5 rounded-full bg-muted-foreground/50',
          !busy && live && playing && 'bg-primary',
        )}
      />
      {text}
    </p>
  )
}

function ToolButton({
  icon: Icon,
  label,
  pressed,
  ...props
}: {
  icon: LucideIcon
  label: string
  /** Present for a toggle; absent for a plain action. */
  pressed?: boolean
} & Omit<React.ComponentProps<'button'>, 'children'>) {
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      aria-pressed={pressed}
      className={cn(
        'inline-flex size-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50',
        pressed && 'bg-muted text-foreground',
      )}
      {...props}
    >
      <Icon className="size-3.5" />
    </button>
  )
}

function LoadButton(props: React.ComponentProps<'button'>) {
  return (
    <button
      type="button"
      className="my-1 block w-full rounded-md py-1 text-center font-sans text-primary hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50"
      {...props}
    />
  )
}

/** A rule across the output with a caption: where history starts, ends, or changes attempt. */
function Boundary({ children, title }: { children: ReactNode; title?: string }) {
  return (
    <p
      title={title}
      className="my-1 flex items-center gap-3 font-sans text-muted-foreground before:h-px before:flex-1 before:bg-border after:h-px after:flex-1 after:bg-border"
    >
      {children}
    </p>
  )
}
