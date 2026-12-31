import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, describe, expect, it } from 'vitest'
import { logController, logPage, logEntry } from '@/test/log-fixtures'
import { LogViewer } from './log-viewer'
import type { LogEntry } from '@/api/types'

const entries = ['debug', 'info', 'warn', 'error'].map((level, i) =>
  logEntry({ id: level, level: level as LogEntry['level'], message: `message ${i}` }),
)
const controller = (extra: Parameters<typeof logController>[0] = {}) =>
  logController({ data: logPage(entries), ...extra })
beforeEach(() => {
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true
  }
})

describe('log viewer', () => {
  it('toggles UI timestamps and applies inclusive structured thresholds, never job severity', () => {
    const { rerender } = render(<LogViewer controller={controller()} structured />)
    expect(screen.queryByText('message 0')).not.toBeInTheDocument()
    expect(screen.getByText('message 1')).toBeVisible()
    fireEvent.change(screen.getByLabelText('Verbosity'), { target: { value: 'warn' } })
    expect(screen.queryByText('message 1')).not.toBeInTheDocument()
    expect(screen.getByText('message 2')).toBeVisible()
    expect(screen.getByText('message 3')).toBeVisible()
    fireEvent.change(screen.getByLabelText('Verbosity'), { target: { value: 'debug' } })
    expect(screen.getByText('message 0')).toBeVisible()
    fireEvent.click(screen.getByLabelText('Timestamps'))
    expect(screen.queryByText(/12:34/)).not.toBeInTheDocument()
    rerender(<LogViewer controller={controller()} />)
    expect(screen.queryByLabelText('Verbosity')).not.toBeInTheDocument()
    expect(screen.queryByText('ERROR')).not.toBeInTheDocument()
  })

  it('wires both boundaries and source controls', () => {
    const logs = controller()
    const { rerender } = render(<LogViewer controller={logs} />)
    expect(screen.getByRole('button', { name: 'Tail' })).toHaveAttribute('aria-pressed', 'true')
    fireEvent.click(screen.getByText('Head'))
    expect(logs.setMode).toHaveBeenCalledWith('head')
    fireEvent.click(screen.getByLabelText('Pause log updates'))
    expect(logs.togglePlaying).toHaveBeenCalledOnce()
    fireEvent.click(screen.getByText('Load older lines'))
    // A followed live tail loads new output itself; paused, the reader asks for it.
    expect(screen.queryByText('Load newer lines')).not.toBeInTheDocument()
    rerender(<LogViewer controller={{ ...logs, playing: false }} />)
    fireEvent.click(screen.getByText('Load newer lines'))
    expect(logs.loadOlder).toHaveBeenCalledOnce()
    expect(logs.loadNewer).toHaveBeenCalledOnce()
  })

  it('keeps navigation enabled during polls and disables finished-source forward controls', () => {
    const { rerender } = render(<LogViewer controller={controller({ polling: true })} />)
    for (const name of ['Head', 'Tail', 'Load older lines'])
      expect(screen.getByText(name)).toBeEnabled()
    expect(screen.getByLabelText('Entries per page')).toBeEnabled()
    rerender(
      <LogViewer
        controller={controller({ data: logPage(entries, { live: false }), hasNewer: false })}
      />,
    )
    expect(screen.getByText('Source finished')).toBeVisible()
    expect(screen.getByLabelText('Pause log updates')).toBeDisabled()
    expect(screen.queryByText('Load newer lines')).not.toBeInTheDocument()
  })

  it('uses a modal dialog, Escape restores focus, and unsupported controls are disabled', async () => {
    const { rerender } = render(<LogViewer controller={controller()} />)
    fireEvent.click(screen.getByLabelText('Maximize log viewer'))
    const modal = screen.getByRole('dialog')
    expect(modal).toHaveAttribute('open')
    fireEvent(modal, new Event('cancel', { bubbles: true, cancelable: true }))
    await waitFor(() => expect(screen.getByLabelText('Maximize log viewer')).toHaveFocus())
    rerender(<LogViewer controller={{ ...controller(), data: { unsupported: true } }} structured />)
    expect(screen.getByText('Log collection is not available for this source.')).toBeVisible()
    expect(screen.getByText('Tail')).toBeDisabled()
    expect(screen.getByLabelText('Verbosity')).toBeDisabled()
  })

  it('closes the maximized dialog from its backdrop but not its content', () => {
    render(<LogViewer controller={controller()} />)
    fireEvent.click(screen.getByLabelText('Maximize log viewer'))
    expect(document.documentElement.style.overflow).toBe('hidden')
    fireEvent.click(screen.getByLabelText('Log output'))
    expect(screen.getByRole('dialog')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('dialog'))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(document.documentElement.style.overflow).toBe('')
  })

  it('marks where output moves between attempts and reports only sources with gaps', () => {
    const [a, b] = ['attempt-aaaaaaaa1111', 'attempt-bbbbbbbb2222']
    const source = {
      node: null,
      truncated: false,
      reclaimed: null,
      reason: null,
      earliestAvailableAt: null,
    }
    render(
      <LogViewer
        controller={controller({
          data: logPage([logEntry({ id: '1', attempt: a }), logEntry({ id: '2', attempt: b })], {
            sources: [
              { ...source, attempt: a!, availability: 'expired' },
              { ...source, attempt: b!, availability: 'available' },
            ],
          }),
        })}
      />,
    )
    expect(screen.getByText('attempt-…aaaa1111')).toBeVisible()
    expect(screen.getByText('attempt-…bbbb2222')).toBeVisible()
    expect(screen.getByText('attempt-…aaaa1111 · expired')).toBeVisible()
    expect(screen.queryByText('attempt-…bbbb2222 · available')).not.toBeInTheDocument()
  })

  it('styles terminal output, carrying state between chunks of the same stream only', () => {
    const chunk = (id: string, stream: LogEntry['stream'], message: string) =>
      logEntry({ id, stream, message, attempt: 'attempt-a' })
    render(
      <LogViewer
        controller={controller({
          data: logPage([
            chunk('1', 'stderr', '\x1b[1;32mINFO\x1b[0m ready \x1b[3'),
            chunk('2', 'stdout', 'plain'),
            chunk('3', 'stderr', '1mfailed'),
          ]),
        })}
      />,
    )
    expect(screen.getByText('INFO')).toHaveClass('font-bold')
    expect(screen.getByText('INFO')).toHaveStyle({ color: 'var(--ansi-2)' })
    expect(screen.getByText('plain')).not.toHaveAttribute('style')
    expect(screen.getByText('failed')).toHaveStyle({ color: 'var(--ansi-1)' })
    expect(screen.getByLabelText('Log output')).toHaveTextContent('INFO ready')
    expect(screen.getByLabelText('Log output').textContent).not.toContain('\x1b')
  })

  it('follows only at the bottom while playing and preserves prepended scroll position', () => {
    const logs = controller()
    const { rerender } = render(<LogViewer controller={logs} />)
    const output = screen.getByLabelText('Log output')
    let height = 1000
    Object.defineProperties(output, {
      scrollHeight: { get: () => height },
      clientHeight: { value: 200 },
    })
    output.scrollTop = 800
    fireEvent.scroll(output)
    rerender(<LogViewer controller={{ ...logs, data: { ...logs.data, entries: [...entries] } }} />)
    expect(output.scrollTop).toBe(1000)
    output.scrollTop = 200
    fireEvent.scroll(output)
    height = 1200
    rerender(<LogViewer controller={{ ...logs, data: { ...logs.data, entries: [...entries] } }} />)
    expect(output.scrollTop).toBe(200)
    fireEvent.click(screen.getByText('Load older lines'))
    height = 1500
    rerender(
      <LogViewer
        controller={{ ...logs, playing: false, data: { ...logs.data, entries: [...entries] } }}
      />,
    )
    expect(output.scrollTop).toBe(500)
    output.scrollTop = 1300
    fireEvent.scroll(output)
    height = 1700
    rerender(
      <LogViewer
        controller={{ ...logs, playing: false, data: { ...logs.data, entries: [...entries] } }}
      />,
    )
    expect(output.scrollTop).toBe(1300)
  })
})
