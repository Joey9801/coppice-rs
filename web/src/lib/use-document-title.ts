import { useEffect } from 'react'

/** Title the browser tab `<title> · Coppice` while mounted. */
export function useDocumentTitle(title: string): void {
  useEffect(() => {
    const previous = document.title
    document.title = `${title} · Coppice`
    return () => {
      document.title = previous
    }
  }, [title])
}
