import type { ReactNode } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'
import { AppSidebar } from './app-sidebar'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children }: { children?: ReactNode }) => <a href="/">{children}</a>,
}))

beforeEach(() => localStorage.clear())

it('starts expanded, and remembers being collapsed', () => {
  const first = render(<AppSidebar />)
  fireEvent.click(screen.getByRole('button', { name: 'Collapse sidebar' }))
  expect(screen.getByRole('button', { name: 'Keep sidebar open' })).toBeInTheDocument()
  first.unmount()

  render(<AppSidebar />)
  fireEvent.click(screen.getByRole('button', { name: 'Keep sidebar open' }))
  expect(screen.getByRole('button', { name: 'Collapse sidebar' })).toBeInTheDocument()
})

it('keeps every link named while collapsed', () => {
  localStorage.setItem('coppice-sidebar', 'collapsed')
  render(<AppSidebar />)
  expect(screen.getAllByRole('link').map((link) => link.textContent)).toEqual([
    'Overview',
    'Jobs',
    'Entities',
    'Nodes',
    'Coordinators',
  ])
})
