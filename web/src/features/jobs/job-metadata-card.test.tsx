import type { ReactNode } from 'react'
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import type { JobDetail } from '@/api/types'
import { JobMetadataCard } from './job-metadata-card'

// IdLink (reached via MetadataValue) renders a TanStack Router `Link`,
// which needs a router context we don't set up in unit tests.
vi.mock('@tanstack/react-router', () => ({
  Link: ({ to, children, ...rest }: { to: string; children?: ReactNode }) => (
    <a href={to} {...rest}>
      {children}
    </a>
  ),
}))

const mutate = vi.fn()
const mutationState = { isPending: false, isError: false, error: null as unknown }

vi.mock('@/api/queries', () => ({
  useUpdateJobMetadata: () => ({ mutate, reset: vi.fn(), ...mutationState }),
}))

const ID = 'job-3f9c2e10-1a2b-4c3d-8e5f-6a7b8c9d0e1f'

function job(metadata: JobDetail['metadata']): JobDetail {
  return { id: ID, metadata } as unknown as JobDetail
}

const button = (name: string) => screen.getByRole('button', { name })
const type = (label: string, value: string) =>
  fireEvent.change(screen.getByLabelText(label), { target: { value } })
const press = (label: string, key: string, init = {}) =>
  fireEvent.keyDown(screen.getByLabelText(label), { key, ...init })

beforeEach(() => {
  mutate.mockReset()
  Object.assign(mutationState, { isPending: false, isError: false, error: null })
})

describe('JobMetadataCard', () => {
  it('lists the entries as Key | Value rows sorted by key', () => {
    render(<JobMetadataCard job={job({ zeta: 'a', alpha: 'b', mid: '' })} />)
    expect(screen.getByRole('columnheader', { name: 'Key' })).toBeInTheDocument()
    const rows = screen.getAllByRole('row').slice(1)
    expect(
      rows.map((r) =>
        within(r)
          .getAllByRole('cell')
          .slice(0, 2)
          .map((c) => c.textContent),
      ),
    ).toEqual([
      ['alpha', 'b'],
      ['mid', 'empty'],
      ['zeta', 'a'],
    ])
  })

  it('offers to add a key when there is no metadata', () => {
    render(<JobMetadataCard job={job({})} />)
    expect(screen.getByText(/No metadata yet/)).toBeInTheDocument()
    fireEvent.click(button('Add a key'))
    expect(screen.getByLabelText('Key')).toHaveFocus()
  })

  it('copies a value', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText } })
    render(<JobMetadataCard job={job({ ticket: 'INC-1' })} />)
    fireEvent.click(button('Copy value of ticket'))
    await waitFor(() => expect(writeText).toHaveBeenCalledWith('INC-1'))
    vi.unstubAllGlobals()
  })

  describe('adding', () => {
    // A JSON-looking value is its own text, never parsed; empty is legal.
    it.each(['INC-1234', '{"a":1}', ''])('saves the value %j verbatim', (value) => {
      render(<JobMetadataCard job={job({ other: 'x' })} />)
      fireEvent.click(button('Add metadata'))
      type('Key', 'ticket')
      type('Value', value)
      fireEvent.click(button('Save'))
      expect(mutate).toHaveBeenCalledWith({ id: ID, set: { ticket: value } }, expect.anything())
    })

    it('saves on Enter from either input and closes once the write lands', () => {
      mutate.mockImplementation((_patch, options) => options.onSuccess())
      render(<JobMetadataCard job={job({ other: 'x' })} />)
      fireEvent.click(button('Add metadata'))
      type('Key', 'ticket')
      press('Key', 'Enter')
      expect(mutate).toHaveBeenCalledTimes(1)
      expect(screen.queryByLabelText('Key')).not.toBeInTheDocument()
    })

    it.each([
      ['bad key!', 'x', 'Key may use only letters, digits and . _ - / : characters.'],
      ['taken', 'x', 'Key already exists.'],
      ['note', 'x'.repeat(1025), 'Value is 1025 bytes; the limit is 1024.'],
    ])('refuses key %j', (key, value, message) => {
      render(<JobMetadataCard job={job({ taken: '1' })} />)
      fireEvent.click(button('Add metadata'))
      expect(screen.queryByRole('alert')).not.toBeInTheDocument()
      type('Key', key)
      type('Value', value)
      expect(screen.getByRole('alert')).toHaveTextContent(message)
      expect(button('Save')).toBeDisabled()
      press('Value', 'Enter')
      expect(mutate).not.toHaveBeenCalled()
    })

    it('is unavailable at the key limit', () => {
      const full = Object.fromEntries(Array.from({ length: 64 }, (_, i) => [`k${i}`, '']))
      render(<JobMetadataCard job={job(full)} />)
      expect(button('A job may carry at most 64 keys')).toBeDisabled()
    })
  })

  describe('editing', () => {
    const edit = () => {
      const view = render(<JobMetadataCard job={job({ ticket: 'INC-1', owner: 'me' })} />)
      fireEvent.click(button('Edit ticket'))
      return view
    }

    it('edits in the row, focused, and saves on Enter', () => {
      edit()
      expect(screen.getByLabelText('Value of ticket')).toHaveFocus()
      expect(screen.getByLabelText('Value of ticket')).toHaveValue('INC-1')
      type('Value of ticket', 'INC-2')
      press('Value of ticket', 'Enter')
      expect(mutate).toHaveBeenCalledWith({ id: ID, set: { ticket: 'INC-2' } }, expect.anything())
    })

    it('does not save on Shift+Enter or on the Enter that settles an IME composition', () => {
      edit()
      type('Value of ticket', 'INC-2')
      press('Value of ticket', 'Enter', { shiftKey: true })
      press('Value of ticket', 'Enter', { isComposing: true })
      expect(mutate).not.toHaveBeenCalled()
    })

    it('cancels on Escape without writing', () => {
      edit()
      type('Value of ticket', 'INC-2')
      press('Value of ticket', 'Escape')
      expect(screen.queryByLabelText('Value of ticket')).not.toBeInTheDocument()
      expect(screen.getByText('INC-1')).toBeInTheDocument()
      expect(mutate).not.toHaveBeenCalled()
    })

    it('closes without a write when nothing changed', () => {
      edit()
      fireEvent.click(button('Save'))
      expect(mutate).not.toHaveBeenCalled()
      expect(button('Edit ticket')).toBeInTheDocument()
    })

    it('locks the other rows while a draft is open', () => {
      edit()
      expect(button('Edit owner')).toBeDisabled()
      expect(button('Remove owner')).toBeDisabled()
      expect(button('Add metadata')).toBeDisabled()
    })

    it('shows the server error in the row and keeps the draft', () => {
      Object.assign(mutationState, { isError: true, error: { message: 'not the leader' } })
      edit()
      expect(screen.getByRole('alert')).toHaveTextContent('not the leader')
      expect(screen.getByLabelText('Value of ticket')).toBeInTheDocument()
    })

    it('blocks saving and cancelling while a write is pending', () => {
      mutationState.isPending = true
      edit()
      expect(button('Saving…')).toBeDisabled()
      press('Value of ticket', 'Escape')
      expect(screen.getByLabelText('Value of ticket')).toBeInTheDocument()
    })

    it('gives up the editor when the key is removed underneath it', () => {
      const { rerender } = edit()
      rerender(<JobMetadataCard job={job({ owner: 'me' })} />)
      expect(button('Edit owner')).toBeEnabled()
    })
  })

  describe('removing', () => {
    it('asks first, then unsets the key', () => {
      render(<JobMetadataCard job={job({ ticket: 'INC-1' })} />)
      fireEvent.click(button('Remove ticket'))
      expect(screen.getByText('Remove?')).toBeInTheDocument()
      expect(button('Confirm removing ticket')).toHaveFocus()
      expect(mutate).not.toHaveBeenCalled()

      fireEvent.click(button('Confirm removing ticket'))
      expect(mutate).toHaveBeenCalledWith({ id: ID, unset: ['ticket'] }, expect.anything())
    })

    it('keeps the key on Escape or the cancel button', () => {
      render(<JobMetadataCard job={job({ ticket: 'INC-1' })} />)
      fireEvent.click(button('Remove ticket'))
      press('Confirm removing ticket', 'Escape')
      expect(screen.queryByText('Remove?')).not.toBeInTheDocument()

      fireEvent.click(button('Remove ticket'))
      fireEvent.click(button('Keep ticket'))
      expect(button('Remove ticket')).toBeInTheDocument()
      expect(mutate).not.toHaveBeenCalled()
    })
  })
})
