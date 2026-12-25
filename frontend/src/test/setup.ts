import '@testing-library/jest-dom/vitest'
import { cleanup, configure } from '@testing-library/react'
import { afterEach } from 'vitest'

// The first test of a file also loads the code of its page, which takes longer than the usual
// second when the machine is busy. What is waited for has to appear all the same.
configure({ asyncUtilTimeout: 10_000 })

// jsdom does not lay out, so it has nothing to scroll.
window.scrollTo = () => undefined

// jsdom has no modal dialogs; the attribute is all the tests look at.
if (!('showModal' in HTMLDialogElement.prototype)) {
  Object.assign(HTMLDialogElement.prototype, {
    showModal(this: HTMLDialogElement) {
      this.open = true
    },
    close(this: HTMLDialogElement) {
      if (!this.open) return
      this.open = false
      this.dispatchEvent(new Event('close'))
    },
  })
}

afterEach(() => {
  cleanup()
  localStorage.clear()
  sessionStorage.clear()
})
