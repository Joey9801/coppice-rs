import { renderHook } from '@testing-library/react'
import { expect, it } from 'vitest'
import { useDocumentTitle } from './use-document-title'

it('titles the tab, follows changes, and restores the old title on unmount', () => {
  document.title = 'Coppice'
  const { rerender, unmount } = renderHook(({ title }) => useDocumentTitle(title), {
    initialProps: { title: 'one' },
  })
  expect(document.title).toBe('one · Coppice')
  rerender({ title: 'two' })
  expect(document.title).toBe('two · Coppice')
  unmount()
  expect(document.title).toBe('Coppice')
})
