import { type ComponentProps, type KeyboardEvent, useId, useRef, useState } from 'react'
import { Check, Copy, type LucideIcon, Pencil, Plus, Trash2, X } from 'lucide-react'
import type { JobDetail } from '@/api/types'
import { useUpdateJobMetadata } from '@/api/queries'
import {
  JOB_METADATA_MAX_KEYS,
  validateMetadataKey,
  validateMetadataValue,
} from '@/lib/job-metadata'
import { useCopy } from '@/lib/use-copy'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Textarea } from '@/components/ui/textarea'
import { MetadataValue } from './metadata-value'

/** Render `error.message` off the mutation without importing the ApiError class. */
function errorMessage(error: unknown): string {
  if (error && typeof error === 'object' && 'message' in error) {
    const message = (error as { message?: unknown }).message
    if (typeof message === 'string') return message
  }
  return 'Something went wrong.'
}

/** The one row being changed; a single slot, so a draft is never competing with another. */
type Active = { mode: 'add' } | { mode: 'edit' | 'remove'; key: string }

export function JobMetadataCard({ job }: { job: JobDetail }) {
  const [activeState, setActive] = useState<Active | null>(null)
  const cardRef = useRef<HTMLDivElement>(null)
  const keys = Object.keys(job.metadata).sort()
  const atKeyLimit = keys.length >= JOB_METADATA_MAX_KEYS

  // The map refreshes underneath us: a key someone else removed takes its
  // open editor with it rather than leaving the card stuck in edit mode.
  const active =
    activeState && (activeState.mode === 'add' || keys.includes(activeState.key))
      ? activeState
      : null
  const drafting = active?.mode === 'add' || active?.mode === 'edit'

  const startAdd = () => setActive({ mode: 'add' })
  // Closing a row unmounts the focused control; keep the keyboard in the card.
  const close = () => {
    setActive(null)
    cardRef.current?.focus({ preventScroll: true })
  }

  return (
    <Card
      ref={cardRef}
      id="metadata"
      tabIndex={-1}
      className="@container scroll-mt-4 overflow-hidden outline-none focus-visible:ring-2 focus-visible:ring-ring"
    >
      <CardHeader className="flex flex-row items-center justify-between gap-2 py-2.5 pr-2 pl-4">
        <CardTitle className="text-sm">Metadata</CardTitle>
        <IconButton
          icon={Plus}
          label={
            atKeyLimit ? `A job may carry at most ${JOB_METADATA_MAX_KEYS} keys` : 'Add metadata'
          }
          disabled={atKeyLimit || drafting}
          onClick={startAdd}
        />
      </CardHeader>

      {keys.length === 0 && active == null ? (
        <div className="flex flex-col items-center gap-3 border-t px-4 py-6 text-center">
          <p className="max-w-xs text-sm text-muted-foreground">
            No metadata yet. Attach a ticket, an owner or a note; a{' '}
            <span className="font-mono text-xs text-foreground">name</span> becomes the job’s title.
          </p>
          <Button type="button" size="sm" variant="outline" onClick={startAdd}>
            <Plus />
            Add a key
          </Button>
        </div>
      ) : (
        <Table className="table-fixed border-t">
          <TableHeader>
            <TableRow className="hover:bg-transparent">
              <TableHead className="h-8 w-[34%] pl-4 @lg:w-[28%]">Key</TableHead>
              <TableHead className="h-8">Value</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {active?.mode === 'add' ? (
              <AddRow jobId={job.id} existingKeys={keys} onClose={close} />
            ) : null}
            {keys.map((key) => {
              const value = job.metadata[key] ?? ''
              if (active?.mode === 'edit' && active.key === key) {
                return (
                  <EditRow
                    key={key}
                    jobId={job.id}
                    metadataKey={key}
                    value={value}
                    onClose={close}
                  />
                )
              }
              return (
                <ReadRow
                  key={key}
                  jobId={job.id}
                  metadataKey={key}
                  value={value}
                  removing={active?.mode === 'remove' && active.key === key}
                  locked={drafting}
                  onEdit={() => setActive({ mode: 'edit', key })}
                  onRemove={() => setActive({ mode: 'remove', key })}
                  onClose={close}
                />
              )
            })}
          </TableBody>
        </Table>
      )}
    </Card>
  )
}

/** A key as the table shows it, in every row state. */
function KeyCell({ children }: { children: string }) {
  return (
    <TableCell className="py-2 pl-4 align-top font-mono text-xs leading-5 wrap-anywhere text-muted-foreground">
      {children}
    </TableCell>
  )
}

function ReadRow({
  jobId,
  metadataKey,
  value,
  removing,
  locked,
  onEdit,
  onRemove,
  onClose,
}: {
  jobId: JobDetail['id']
  metadataKey: string
  value: string
  removing: boolean
  /** Another row holds an unsaved draft, which opening this one would discard. */
  locked: boolean
  onEdit: () => void
  onRemove: () => void
  onClose: () => void
}) {
  const mutation = useUpdateJobMetadata()
  const { copied, copy } = useCopy(value)

  const cancelRemove = () => {
    mutation.reset()
    onClose()
  }

  return (
    <TableRow className={cn('group', removing && 'bg-destructive/5 hover:bg-destructive/5')}>
      <KeyCell>{metadataKey}</KeyCell>
      <TableCell
        className={cn(
          'relative py-2 pr-4 align-top leading-5 [@media(hover:none)]:pr-24',
          removing && 'pr-32 [@media(hover:none)]:pr-32',
        )}
      >
        {value === '' ? (
          <span className="text-muted-foreground italic">empty</span>
        ) : (
          <MetadataValue value={value} />
        )}
        {removing && mutation.isError ? <RowError>{errorMessage(mutation.error)}</RowError> : null}

        {removing ? (
          // Keyed apart from the actions below, or React would reuse their
          // buttons and leave focus on "Keep" instead of the confirmation.
          <div
            key="confirm"
            className="absolute top-1.5 right-2 flex items-center gap-0.5"
            onKeyDown={(e) => {
              if (e.key === 'Escape' && !mutation.isPending) cancelRemove()
            }}
          >
            <span className="mr-1 text-xs font-medium text-destructive">Remove?</span>
            <IconButton
              icon={Check}
              label={`Confirm removing ${metadataKey}`}
              className="text-destructive hover:text-destructive"
              autoFocus
              disabled={mutation.isPending}
              onClick={() =>
                mutation.mutate({ id: jobId, unset: [metadataKey] }, { onSuccess: onClose })
              }
            />
            <IconButton
              icon={X}
              label={`Keep ${metadataKey}`}
              disabled={mutation.isPending}
              onClick={cancelRemove}
            />
          </div>
        ) : (
          // Floated over the row, so values get the card's full width. Where
          // there is no hover it is always shown, in space the cell reserves.
          <div
            key="actions"
            className="absolute top-1 right-1.5 flex gap-0.5 rounded-md border bg-card p-px opacity-0 shadow-sm transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 [@media(hover:none)]:border-transparent [@media(hover:none)]:opacity-100 [@media(hover:none)]:shadow-none"
          >
            <IconButton
              icon={copied ? Check : Copy}
              label={`Copy value of ${metadataKey}`}
              onClick={copy}
            />
            <IconButton
              icon={Pencil}
              label={`Edit ${metadataKey}`}
              disabled={locked}
              onClick={onEdit}
            />
            <IconButton
              icon={Trash2}
              label={`Remove ${metadataKey}`}
              className="hover:text-destructive"
              disabled={locked}
              onClick={onRemove}
            />
          </div>
        )}
      </TableCell>
    </TableRow>
  )
}

function EditRow({
  jobId,
  metadataKey,
  value: initial,
  onClose,
}: {
  jobId: JobDetail['id']
  metadataKey: string
  value: string
  onClose: () => void
}) {
  const mutation = useUpdateJobMetadata()
  const [value, setValue] = useState(initial)
  // An empty value is legal (ADR 0042), so the byte limit is all there is to
  // check.
  const error = validateMetadataValue(value)
  const canSave = !error && !mutation.isPending

  const save = () => {
    if (!canSave) return
    if (value === initial) onClose()
    else mutation.mutate({ id: jobId, set: { [metadataKey]: value } }, { onSuccess: onClose })
  }

  const cancel = () => {
    if (!mutation.isPending) onClose()
  }

  return (
    <TableRow className="bg-muted/40 hover:bg-muted/40" onKeyDown={editorKeys(save, cancel)}>
      <KeyCell>{metadataKey}</KeyCell>
      <TableCell className="py-1 pr-2 pl-1 align-top">
        <div className="flex items-start gap-1.5">
          <ValueInput
            value={value}
            onChange={setValue}
            label={`Value of ${metadataKey}`}
            invalid={error != null}
            autoFocus
          />
          <EditorActions
            canSave={canSave}
            pending={mutation.isPending}
            save={save}
            cancel={cancel}
          />
        </div>
        <EditorErrors validation={error} mutation={mutation} />
      </TableCell>
    </TableRow>
  )
}

function AddRow({
  jobId,
  existingKeys,
  onClose,
}: {
  jobId: JobDetail['id']
  existingKeys: string[]
  onClose: () => void
}) {
  const mutation = useUpdateJobMetadata()
  const listId = useId()
  const [key, setKey] = useState('')
  const [value, setValue] = useState('')

  // An untouched key disables Save without scolding.
  const keyError =
    key === ''
      ? null
      : (validateMetadataKey(key) ?? (existingKeys.includes(key) ? 'Key already exists.' : null))
  const valueError = validateMetadataValue(value)
  const canSave = key !== '' && !keyError && !valueError && !mutation.isPending

  const save = () => {
    if (!canSave) return
    mutation.mutate({ id: jobId, set: { [key]: value } }, { onSuccess: onClose })
  }

  const cancel = () => {
    if (!mutation.isPending) onClose()
  }

  return (
    <TableRow className="bg-muted/40 hover:bg-muted/40" onKeyDown={editorKeys(save, cancel)}>
      {/* One cell, so the two inputs can stack when the card is narrow. */}
      <TableCell colSpan={2} className="py-1 pr-2 pl-2 align-top">
        <div className="flex items-start gap-1.5">
          <div className="flex min-w-0 flex-1 flex-wrap gap-1.5">
            <Input
              aria-label="Key"
              aria-invalid={keyError != null}
              autoFocus
              autoComplete="off"
              spellCheck={false}
              list={listId}
              placeholder="key"
              value={key}
              onChange={(e) => setKey(e.target.value)}
              className="h-8 min-w-32 flex-1 bg-background px-2 font-mono text-xs"
            />
            <datalist id={listId}>
              {['name', 'description']
                .filter((k) => !existingKeys.includes(k))
                .map((k) => (
                  <option key={k} value={k} />
                ))}
            </datalist>
            <div className="min-w-44 flex-2">
              <ValueInput
                value={value}
                onChange={setValue}
                label="Value"
                invalid={valueError != null}
              />
            </div>
          </div>
          <EditorActions
            canSave={canSave}
            pending={mutation.isPending}
            save={save}
            cancel={cancel}
          />
        </div>
        <EditorErrors validation={keyError ?? valueError} mutation={mutation} />
      </TableCell>
    </TableRow>
  )
}

/** Enter saves and Escape cancels, from whichever input has focus. */
function editorKeys(save: () => void, cancel: () => void) {
  return (e: KeyboardEvent) => {
    // An IME uses both keys to settle its own composition.
    if (e.nativeEvent.isComposing) return
    if (e.key === 'Escape') cancel()
    // Buttons handle their own Enter; Shift+Enter is a line break.
    else if (e.key === 'Enter' && !e.shiftKey && !(e.target instanceof HTMLButtonElement)) {
      e.preventDefault()
      save()
    }
  }
}

/** A textarea, not an input: values may hold line breaks an input would strip. */
function ValueInput({
  value,
  onChange,
  label,
  invalid,
  autoFocus,
}: {
  value: string
  onChange: (value: string) => void
  label: string
  invalid: boolean
  autoFocus?: boolean
}) {
  return (
    <Textarea
      rows={1}
      aria-label={label}
      aria-invalid={invalid}
      title="Enter to save, Shift+Enter for a new line, Escape to cancel"
      autoFocus={autoFocus}
      onFocus={(e) => e.target.setSelectionRange(value.length, value.length)}
      placeholder="value"
      value={value}
      onChange={(e) => onChange(e.target.value)}
      className="max-h-48 min-h-8 bg-background px-2 py-[5px] leading-5"
    />
  )
}

function EditorActions({
  canSave,
  pending,
  save,
  cancel,
}: {
  canSave: boolean
  pending: boolean
  save: () => void
  cancel: () => void
}) {
  return (
    <div className="flex shrink-0 gap-0.5 pt-1">
      <IconButton
        icon={Check}
        label={pending ? 'Saving…' : 'Save'}
        className="text-primary hover:text-primary"
        disabled={!canSave}
        onClick={save}
      />
      <IconButton icon={X} label="Cancel" disabled={pending} onClick={cancel} />
    </div>
  )
}

function EditorErrors({
  validation,
  mutation,
}: {
  validation: string | null
  mutation: { isError: boolean; error: unknown }
}) {
  if (validation) return <RowError>{validation}</RowError>
  if (mutation.isError) return <RowError>{errorMessage(mutation.error)}</RowError>
  return null
}

function RowError({ children }: { children: string }) {
  return (
    <p role="alert" className="mt-1 text-xs wrap-anywhere text-destructive">
      {children}
    </p>
  )
}

/** A quiet square button whose icon is explained by its label. */
function IconButton({
  icon: Icon,
  label,
  className,
  ...props
}: { icon: LucideIcon; label: string } & Omit<ComponentProps<typeof Button>, 'children'>) {
  return (
    <Button
      type="button"
      variant="ghost"
      size="icon"
      aria-label={label}
      title={label}
      className={cn('size-6 text-muted-foreground', className)}
      {...props}
    >
      <Icon className="size-3.5" />
    </Button>
  )
}
