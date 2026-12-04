import { describe, it, expect } from 'vitest'
import { mount } from '@vue/test-utils'
import ExternalStoreWarning from '@/components/ExternalStoreWarning.vue'

// What Flyover says before it opens a project on a store on another server
// than its configured one: where the data would go.

function reads(wrapper) {
  return wrapper.text().replace(/\s+/g, ' ').trim()
}

describe('ExternalStoreWarning', () => {
  it('names the server, and says the data is sent there', () => {
    const wrapper = mount(ExternalStoreWarning, {
      props: {
        store: { url: 'https://store.example.org/repositories/aya', repository: 'aya' },
        storeLabel: 'RDF store',
      },
    })

    expect(wrapper.attributes('role')).toBe('alert')
    expect(reads(wrapper)).toBe(
      'This RDF store is on another server: store.example.org ' +
        'With this project open, every step works on that server. The data you ingest, ' +
        'and what you describe and annotate, are sent to store.example.org, not to ' +
        "Flyover's configured RDF store. Go on only if you trust that server and where " +
        'this map came from.'
    )
    // The server stands out twice: in the heading and in the sentence.
    expect(wrapper.findAll('strong').map((part) => part.text())).toEqual([
      'This RDF store is on another server: store.example.org',
      'store.example.org',
    ])
  })

  it('shows the port when the address names one, and never the credentials', () => {
    const wrapper = mount(ExternalStoreWarning, {
      props: { store: { url: 'http://user:secret@store.example.org:7200/repositories/aya' } },
    })

    expect(reads(wrapper)).toContain('This store is on another server: store.example.org:7200')
    expect(reads(wrapper)).not.toContain('secret')
  })

  it('shows an address it cannot read as it stands', () => {
    const wrapper = mount(ExternalStoreWarning, { props: { store: { url: 'somewhere odd' } } })

    expect(reads(wrapper)).toContain('This store is on another server: somewhere odd')
  })
})
