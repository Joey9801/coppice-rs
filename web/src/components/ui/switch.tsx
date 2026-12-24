import type { ReactNode } from 'react'
import { cn } from '@/lib/utils'

export interface SwitchProps {
  checked: boolean
  onCheckedChange: (checked: boolean) => void
  /** The visible label, which also names the control. */
  children: ReactNode
  className?: string
}

/** A labelled on/off switch for a view setting that applies at once. */
function Switch({ checked, onCheckedChange, children, className }: SwitchProps) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      data-slot="switch"
      onClick={() => onCheckedChange(!checked)}
      className={cn(
        'group inline-flex items-center gap-2 rounded-md text-xs text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
        className,
      )}
    >
      {children}
      <span
        className={cn(
          'inline-flex h-4 w-7 shrink-0 items-center rounded-full p-0.5 transition-colors',
          checked ? 'bg-primary' : 'bg-muted-foreground/40',
        )}
      >
        <span
          className={cn(
            'size-3 rounded-full bg-background shadow-sm transition-transform',
            checked && 'translate-x-3',
          )}
        />
      </span>
    </button>
  )
}

export { Switch }
