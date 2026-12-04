import { describe, it, expect, beforeEach, vi } from 'vitest'
import { mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { nextTick, reactive } from 'vue'

// A page that needs the store waits for it in its place: while nobody has
// chosen what to work on, and until the first answer. Once open, a page
// stays open; the next one waits again.

const route = reactive({ path: '/describe', meta: { needsStore: true } })

vi.mock('vue-router', () => ({ useRoute: () => route }))
vi.mock('@/services/api', () => ({
  default: { get: vi.fn(), put: vi.fn(), post: vi.fn(), delete: vi.fn() },
}))
vi.mock('@/lib/db', () => ({
  getData: vi.fn(async () => null),
  saveData: vi.fn(async () => {}),
  deleteData: vi.fn(async () => {}),
}))
vi.mock('@/composables/useNavigation', () => ({ refreshDataExists: vi.fn(async () => {}) }))

import StoreWait from '@/components/StoreWait.vue'
import { useStoreGate } from '@/composables/useStoreGate'
import { useProjectStore } from '@/stores/project'

function title(wrapper) {
  return wrapper.find('.store-wait-title').text()
}

function detail(wrapper) {
  const found = wrapper.find('.store-wait-detail')
  return found.exists() ? found.text() : ''
}

describe('StoreWait', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    // A step of the RDF workflow, as the route table has it.
    route.path = '/describe'
    route.meta = { workflow: 'rdf', needsStore: true }
  })

  it('says Flyover waits for a project choice, without dots', () => {
    const wrapper = mount(StoreWait, { props: { reason: 'waiting' } })

    expect(title(wrapper)).toBe('Waiting for a project choice')
    expect(detail(wrapper)).toBe('Choose a project, or continue without one, and this page opens.')
    expect(wrapper.find('.store-wait-dots').exists()).toBe(false)
    expect(wrapper.attributes('role')).toBe('status')
  })

  it('says Flyover connects to the store, with the dots counting up out of screen readers', async () => {
    vi.useFakeTimers()
    try {
      const wrapper = mount(StoreWait, { props: { reason: 'connecting' } })

      expect(title(wrapper)).toBe('Connecting to the RDF store.')
      expect(detail(wrapper)).toBe('')
      await vi.advanceTimersByTimeAsync(800)
      expect(wrapper.find('.store-wait-dots').text()).toBe('...')
      expect(wrapper.find('.store-wait-dots').attributes('aria-hidden')).toBe('true')
    } finally {
      vi.useRealTimers()
    }
  })

  it('offers nothing to click: Flyover starts no store', () => {
    for (const reason of ['waiting', 'connecting']) {
      expect(mount(StoreWait, { props: { reason } }).find('button').exists()).toBe(false)
    }
  })

  it("names the store of the workflow whose page waits, as the workflow list does", () => {
    route.meta = { workflow: 'omop', needsStore: true }

    const connecting = mount(StoreWait, { props: { reason: 'connecting' } })

    expect(title(connecting)).toMatch(/^Connecting to the OMOP database/)
  })
})

describe('useStoreGate', () => {
  let project

  const Harness = {
    setup() {
      return useStoreGate()
    },
    template: '<p>{{ waitingFor }}</p>',
  }

  function state(value) {
    project.storeStatus = { state: value, reason: '', checking: false }
  }

  beforeEach(() => {
    setActivePinia(createPinia())
    project = useProjectStore()
    project.ready = true
    route.path = '/describe'
    route.meta = { needsStore: true }
  })

  it('waits until Flyover knows whether it will ask for a project', async () => {
    project.ready = false
    state('reachable')
    const wrapper = mount(Harness)
    expect(wrapper.text()).toBe('connecting')

    // Loaded on a page of the RDF workflow the tab has not entered yet:
    // the pop-up asks for the project.
    project.ready = true
    project.picker = { open: true, mode: 'enter' }
    await nextTick()
    expect(wrapper.text()).toBe('waiting')
  })

  it('keeps a store page waiting until someone chooses and the store has answered', async () => {
    project.picker = { open: true, mode: 'enter' }
    state('reachable')
    const wrapper = mount(Harness)
    expect(wrapper.text()).toBe('waiting')

    project.picker = { open: false, mode: 'enter' }
    state('unknown')
    await nextTick()
    expect(wrapper.text()).toBe('connecting')

    state('reachable')
    await nextTick()
    expect(wrapper.text()).toBe('')
  })

  it('waits on a page of a workflow the tab has not entered, before the pop-up opens', async () => {
    route.meta = { needsStore: true, workflow: 'rdf' }
    state('reachable')
    const wrapper = mount(Harness)
    expect(wrapper.text()).toBe('waiting')

    project.workflow = 'rdf'
    await nextTick()
    expect(wrapper.text()).toBe('')
  })

  it('waits for the first answer, and for a server that says nobody chose', async () => {
    state('unknown')
    const wrapper = mount(Harness)
    expect(wrapper.text()).toBe('connecting')

    state('waiting')
    await nextTick()
    expect(wrapper.text()).toBe('waiting')
  })

  it('lets a page open on a store that does not answer, and says why above it', () => {
    project.storeStatus = { state: 'unreachable', reason: 'No answer.', checking: false }
    const TroubleHarness = {
      setup() {
        return useStoreGate()
      },
      template: '<p>{{ waitingFor }}|{{ trouble }}</p>',
    }

    expect(mount(TroubleHarness).text()).toBe('|No answer.')
  })

  it('keeps an open page open when the server forgets the choice, and the next page waits', async () => {
    state('reachable')
    const wrapper = mount(Harness)

    state('waiting')
    await nextTick()
    expect(wrapper.text()).toBe('')

    route.path = '/annotate'
    await nextTick()
    expect(wrapper.text()).toBe('waiting')
  })

  it('holds a page of the workflow that works without the store until the tab chose', async () => {
    route.path = '/share/mock'
    route.meta = { workflow: 'rdf' }
    project.ready = false
    state('unknown')
    const wrapper = mount(Harness)
    // A link led here: the pop-up asks, and the page waits for the answer.
    expect(wrapper.text()).toBe('waiting')

    project.workflow = 'rdf'
    await nextTick()
    // The store does not hold it, whatever it does.
    expect(wrapper.text()).toBe('')
  })

  it('never holds up a page that works without the store, once the tab is in', () => {
    route.path = '/rdf'
    route.meta = { workflow: 'rdf' }
    project.workflow = 'rdf'
    project.ready = false
    state('unknown')

    expect(mount(Harness).text()).toBe('')
  })

  it('never holds up a page outside the workflows, the pop-up open over it or not', () => {
    route.path = '/'
    route.meta = {}
    project.picker = { open: true, mode: 'enter', target: '/rdf' }
    state('unknown')

    expect(mount(Harness).text()).toBe('')
  })

  it('does not hold a page up for the pop-up opened to switch projects', () => {
    project.picker = { open: true, mode: 'switch' }
    state('reachable')

    expect(mount(Harness).text()).toBe('')
  })
})
