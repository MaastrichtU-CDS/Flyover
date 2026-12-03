import { describe, it, expect, beforeEach, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia, setActivePinia } from 'pinia'
import { reactive } from 'vue'

const route = reactive({ path: '/describe', meta: { workflow: 'rdf' } })
const router = { push: vi.fn() }

vi.mock('vue-router', () => ({ useRoute: () => route, useRouter: () => router }))

vi.mock('@/services/api', () => ({
  default: { get: vi.fn(), put: vi.fn(), post: vi.fn(), delete: vi.fn() },
}))
vi.mock('@/lib/db', () => ({
  getData: vi.fn(async () => null),
  saveData: vi.fn(async () => {}),
  deleteData: vi.fn(async () => {}),
}))
vi.mock('@/composables/useNavigation', () => ({
  refreshDataExists: vi.fn(async () => {}),
}))

import ProjectStatusBar from '@/components/ProjectStatusBar.vue'
import { useProjectStore } from '@/stores/project'
import { useWorkflowsStore } from '@/stores/workflows'

// The strip above the step bar says which RDF store Flyover works on,
// whether it answers, and which project is open; on the home page, that no
// workflow is chosen yet.

const CONFIGURED = {
  kind: 'rdf-store',
  repository: 'userRepo',
  url: 'http://rdf-store:7200/repositories/userRepo',
  source: 'configured',
  note: '',
}

// The text as it reads: the separators sit between flex items, so the
// template's spaces around them are not kept.
function reads(wrapper) {
  return wrapper.text().replace(/\s*·\s*/g, ' · ').replace(/\s+/g, ' ').trim()
}

// The tooltip a part of the bar shows on hover, in the step tiles' style.
async function tipOf(part) {
  await part.find('.hover-tip').trigger('mouseenter')
  const tip = part.find('[role="tooltip"]')
  expect(tip.classes()).toEqual(expect.arrayContaining(['bootstrap-tooltip', 'is-below']))
  return tip.text()
}

function mountBar(state = {}) {
  const project = useProjectStore()
  project.store = CONFIGURED
  project.storeStatus = { state: 'reachable', reason: '', checking: false }
  Object.assign(project, state)
  vi.spyOn(project, 'refreshStoreStatus').mockResolvedValue()
  return { wrapper: mount(ProjectStatusBar), project }
}

describe('ProjectStatusBar', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    localStorage.clear()
    route.path = '/describe'
    route.meta = { workflow: 'rdf' }
    router.push.mockClear()
  })

  it('names the RDF store and its repository, and says it is connected', async () => {
    const { wrapper } = mountBar()
    const storePart = wrapper.find('#statusbar-store')

    expect(reads(storePart)).toBe('RDF store · userRepo · Connection to the store: Connected')
    expect(storePart.find('strong').text()).toBe('userRepo')
    expect(storePart.find('.statusbar-dot').classes()).toContain('is-reachable')
    expect(storePart.find('.sr-only').text()).toBe('Connection to the store:')
    // The hover is short: just where the store is.
    expect(await tipOf(storePart)).toBe('http://rdf-store:7200/repositories/userRepo')
    expect(storePart.attributes('title')).toBeUndefined()
  })

  it('hides the hover again when the pointer leaves', async () => {
    const { wrapper } = mountBar()
    const storePart = wrapper.find('#statusbar-store')

    await tipOf(storePart)
    await storePart.find('.hover-tip').trigger('mouseleave')

    expect(storePart.find('[role="tooltip"]').exists()).toBe(false)
  })

  it('shows a store that cannot be reached, with the reason on hover', async () => {
    const { wrapper } = mountBar({
      storeStatus: {
        state: 'unreachable',
        reason: 'The store has no repository named \'aya\'.',
        checking: false,
      },
    })
    const storePart = wrapper.find('#statusbar-store')

    expect(storePart.find('.statusbar-dot').classes()).toContain('is-unreachable')
    expect(wrapper.find('#statusbar-connection').text()).toMatch(/Not connected$/)
    expect(await tipOf(storePart)).toBe(
      "http://rdf-store:7200/repositories/userRepo\nThe store has no repository named 'aya'."
    )
  })

  it('says on hover that a store on another server gets the data', async () => {
    const { wrapper } = mountBar({
      store: {
        kind: 'rdf-store',
        repository: 'aya',
        url: 'https://store.example.org/repositories/aya',
        source: 'project',
        note: '',
        external: true,
      },
    })

    expect(await tipOf(wrapper.find('#statusbar-store'))).toBe(
      'https://store.example.org/repositories/aya\n' +
        "Named by the open project's map.\n" +
        "On another server than Flyover's configured store: the data is sent there."
    )
  })

  it('checks the connection again on a click', async () => {
    const { wrapper, project } = mountBar()

    const button = wrapper.find('#statusbar-connection')
    expect(button.element.tagName).toBe('BUTTON')
    await button.trigger('focusin')
    const tip = wrapper.find('[role="tooltip"]')
    expect(tip.text()).toBe('Check the connection again')
    expect(button.attributes('aria-describedby')).toBe(tip.attributes('id'))
    await button.trigger('click')

    expect(project.refreshStoreStatus).toHaveBeenCalledTimes(1)
  })

  it('checks the connection again on every step, but not before the first', async () => {
    const { project } = mountBar()
    await flushPromises()
    expect(project.refreshStoreStatus).not.toHaveBeenCalled()

    route.path = '/annotate'
    await flushPromises()
    route.path = '/share'
    await flushPromises()

    expect(project.refreshStoreStatus).toHaveBeenCalledTimes(2)
  })

  it('pulses the dot while a check is under way, keeping the last answer', () => {
    const { wrapper } = mountBar({
      storeStatus: { state: 'reachable', reason: '', checking: true },
    })

    expect(wrapper.find('.statusbar-dot').classes()).toEqual(
      expect.arrayContaining(['is-reachable', 'is-checking'])
    )
    expect(wrapper.find('#statusbar-connection').text()).toMatch(/Connected$/)
  })

  it('lines up with the page content, not the step bar', () => {
    const { wrapper } = mountBar()

    expect(wrapper.find('.statusbar-inner').classes()).toEqual(
      expect.arrayContaining(['container', 'container-flyover'])
    )
  })

  it('says a project\'s map named the store, and nothing more', async () => {
    const { wrapper } = mountBar({
      store: {
        ...CONFIGURED,
        url: 'http://localhost:7200/repositories/aya',
        repository: 'aya',
        source: 'project',
        note: 'The map\'s endpoint names this machine (localhost), …',
      },
    })

    expect(await tipOf(wrapper.find('#statusbar-store'))).toBe(
      "http://localhost:7200/repositories/aya\nNamed by the open project's map."
    )
  })

  describe("when the project's map names another place than the installation's store", () => {
    // The store the installation is set up with, as its users reach it.
    const BESIDE = {
      ...CONFIGURED,
      url: 'http://localhost:7200/repositories/userRepo',
      mapEndpoint: '',
      mismatch: '',
    }

    // The notice's own hover, in the step tiles' style.
    async function noticeTip(wrapper) {
      const notice = wrapper.find('#statusbar-mismatch')
      await notice.trigger('focusin')
      const tip = wrapper.find('#statusbar-store [role="tooltip"]')
      expect(notice.attributes('aria-describedby')).toBe(tip.attributes('id'))
      return tip.text()
    }

    it('says nothing while the two agree', () => {
      const { wrapper } = mountBar({
        store: { ...BESIDE, mapEndpoint: BESIDE.url },
        configuredStore: BESIDE,
      })

      expect(wrapper.find('#statusbar-mismatch').exists()).toBe(false)
      expect(reads(wrapper.find('#statusbar-store'))).toBe(
        'RDF store · userRepo · Connection to the store: Connected'
      )
    })

    it('says beside the store that Flyover works on another server than the configured one', async () => {
      const { wrapper } = mountBar({
        store: {
          kind: 'rdf-store',
          repository: 'aya',
          url: 'https://store.example.org/repositories/aya',
          source: 'project',
          note: '',
          external: true,
          mapEndpoint: 'https://store.example.org/repositories/aya',
          mismatch: 'server',
        },
        configuredStore: BESIDE,
      })
      const notice = wrapper.find('#statusbar-mismatch')

      // Between the store and its connection.
      expect(reads(wrapper.find('#statusbar-store'))).toBe(
        'RDF store · aya Not the configured store · Connection to the store: Connected'
      )
      expect(notice.attributes('role')).toBe('note')
      // The keyboard reaches its explanation too.
      expect(notice.attributes('tabindex')).toBe('0')
      expect(notice.find('i').attributes('aria-hidden')).toBe('true')
      expect(await noticeTip(wrapper)).toBe(
        "The project's map names a store on another server than Flyover's configured one, and Flyover works on the map's.\n" +
          'The map: https://store.example.org/repositories/aya\n' +
          'Configured: http://localhost:7200/repositories/userRepo'
      )
    })

    it('says that the repository is not the configured one', async () => {
      const { wrapper } = mountBar({
        store: {
          ...BESIDE,
          repository: 'aya',
          url: 'http://localhost:7200/repositories/aya',
          source: 'project',
          mapEndpoint: 'http://localhost:7200/repositories/aya',
          mismatch: 'repository',
        },
        configuredStore: BESIDE,
      })

      expect(wrapper.find('#statusbar-mismatch').text()).toBe('Not the configured repository')
      expect(await noticeTip(wrapper)).toContain(
        'The map: http://localhost:7200/repositories/aya\nConfigured: http://localhost:7200/repositories/userRepo'
      )
    })

    it("says that Flyover does not work at the address the map wrote", async () => {
      const { wrapper } = mountBar({
        store: {
          ...BESIDE,
          repository: 'aya',
          url: 'http://localhost:7200/repositories/aya',
          source: 'project',
          mapEndpoint: 'http://localhost:7201/repositories/aya',
          mismatch: 'address',
        },
        configuredStore: BESIDE,
      })

      expect(wrapper.find('#statusbar-mismatch').text()).toBe("Not the map's address")
      expect(await noticeTip(wrapper)).toContain(
        'The map: http://localhost:7201/repositories/aya\nFlyover works on: http://localhost:7200/repositories/aya'
      )
    })

    it('keeps its hover apart from the store\'s own', async () => {
      const { wrapper } = mountBar({
        store: {
          ...BESIDE,
          source: 'project',
          mapEndpoint: 'http://localhost:7201/repositories/userRepo',
          mismatch: 'address',
        },
        configuredStore: BESIDE,
      })

      expect(await tipOf(wrapper.find('#statusbar-store'))).toBe(
        "http://localhost:7200/repositories/userRepo\nNamed by the open project's map."
      )
      await wrapper.find('#statusbar-store .hover-tip').trigger('mouseleave')
      await wrapper.find('#statusbar-mismatch').trigger('focusin')
      expect(wrapper.findAll('#statusbar-store [role="tooltip"]')).toHaveLength(1)
      await wrapper.find('#statusbar-mismatch').trigger('keydown', { key: 'Escape' })
      expect(wrapper.find('#statusbar-store [role="tooltip"]').exists()).toBe(false)
    })

    it('says nothing while Flyover waits for a project choice', () => {
      const { wrapper } = mountBar({
        store: { ...BESIDE, mismatch: 'address', mapEndpoint: 'http://localhost:7201/repositories/userRepo' },
        configuredStore: BESIDE,
        storeStatus: { state: 'waiting', reason: '', checking: false },
      })

      expect(wrapper.find('#statusbar-mismatch').exists()).toBe(false)
    })
  })

  it('says when it has not heard from the server yet', async () => {
    const { wrapper } = mountBar({
      store: null,
      storeStatus: { state: 'unknown', reason: '', checking: false },
    })
    const storePart = wrapper.find('#statusbar-store')

    expect(reads(storePart)).toBe('RDF store · Connection to the store: Connecting.')
    expect(storePart.find('.statusbar-dot').classes()).toContain('is-unknown')
    expect(await tipOf(storePart)).toBe('Flyover has not heard from the server yet.')
  })

  it('waits for a project choice, naming no store, until someone chooses', async () => {
    const { wrapper } = mountBar({ storeStatus: { state: 'waiting', reason: '', checking: false } })
    const storePart = wrapper.find('#statusbar-store')

    expect(reads(storePart)).toBe('Waiting for a project choice')
    expect(storePart.find('.statusbar-dot').exists()).toBe(false)
    expect(storePart.find('#statusbar-store-button').exists()).toBe(false)
    expect(await tipOf(storePart)).toBe(
      'Flyover knows which store to work on once you choose a project, or continue without one.'
    )
  })

  it('waits while the pop-up asks this tab for its project, whatever the server chose', () => {
    const { wrapper } = mountBar({ picker: { open: true, mode: 'enter' } })

    expect(reads(wrapper.find('#statusbar-store'))).toBe('Waiting for a project choice')
  })

  it('names the store again when the pop-up was opened to switch', () => {
    const { wrapper } = mountBar({ picker: { open: true, mode: 'switch' } })

    expect(reads(wrapper.find('#statusbar-store'))).toBe(
      'RDF store · userRepo · Connection to the store: Connected'
    )
  })

  it('says it is connecting until the first answer, with the dots counting up', async () => {
    vi.useFakeTimers()
    try {
      const { wrapper } = mountBar({
        storeStatus: { state: 'unknown', reason: '', checking: false },
      })
      const storePart = wrapper.find('#statusbar-store')

      expect(reads(storePart)).toBe('RDF store · userRepo · Connection to the store: Connecting.')
      expect(storePart.find('.statusbar-dot').classes()).toContain('is-unknown')
      await vi.advanceTimersByTimeAsync(400)
      expect(reads(storePart)).toMatch(/Connecting\.\.$/)
      await vi.advanceTimersByTimeAsync(800)
      expect(reads(storePart)).toMatch(/Connecting\.$/)
      // Screen readers hear the word, not the dots.
      expect(storePart.find('.statusbar-dots').attributes('aria-hidden')).toBe('true')
    } finally {
      vi.useRealTimers()
    }
  })

  it('offers nothing to start a store with: Flyover starts none', () => {
    for (const state of ['reachable', 'unreachable', 'unknown']) {
      setActivePinia(createPinia())
      const { wrapper } = mountBar({ storeStatus: { state, reason: '', checking: false } })
      expect(wrapper.find('#statusbar-start').exists()).toBe(false)
      wrapper.unmount()
    }
  })

  it('says when the work uses no database', () => {
    const { wrapper } = mountBar({ storeStatus: { state: 'none', reason: '', checking: false } })

    expect(reads(wrapper.find('#statusbar-store'))).toBe('No database in use')
  })

  it('shows "No project" without one, and the way to choose one', async () => {
    const { wrapper, project } = mountBar()
    const projectPart = wrapper.find('#statusbar-project')

    expect(reads(projectPart)).toBe('No project · Choose a project · Exit RDF')
    expect(await tipOf(projectPart)).toContain('the standard RDF flow')

    await wrapper.find('#statusbar-switch').trigger('click')
    expect(project.picker).toEqual({ open: true, mode: 'switch', workflow: 'rdf', target: null })
  })

  it("names the workflow's own store and standard flow, as the workflow list does", async () => {
    // Only RDF is built; nothing in the strip is RDF's own.
    route.path = '/omop'
    route.meta = { workflow: 'omop' }
    const { wrapper } = mountBar()
    const projectPart = wrapper.find('#statusbar-project')

    expect(reads(wrapper.find('#statusbar-store'))).toMatch(/^OMOP database · userRepo · /)
    expect(reads(projectPart)).toBe('No project · Choose a project · Exit OMOP')
    expect(await tipOf(projectPart)).toContain('the standard OMOP flow')
  })

  it('offers to switch an open project', async () => {
    const { wrapper, project } = mountBar({ project: { name: 'AYA mapping' } })

    expect(wrapper.find('#statusbar-switch').text()).toBe('Switch project')
    await wrapper.find('#statusbar-switch').trigger('click')
    expect(project.picker.open).toBe(true)
  })

  it('names the open project with its version, and tells more on hover', async () => {
    const { wrapper } = mountBar({
      project: {
        name: 'AYA mapping',
        version: '1.2.0',
        description: 'Centre A',
        schemaName: 'AYA schema',
        fileName: 'aya.jsonld',
        sourceUrl: '',
      },
    })
    const projectPart = wrapper.find('#statusbar-project')

    expect(reads(projectPart)).toBe('Project: AYA mapping · v1.2.0 · Switch project · Exit RDF')
    expect(await tipOf(projectPart)).toBe(
      'AYA mapping · v1.2.0\nCentre A\nSchema: AYA schema\nFile: aya.jsonld'
    )
  })

  it('names a project without a version or a name of its own after its schema', async () => {
    const { wrapper } = mountBar({
      project: {
        name: 'REPLACE_WITH_YOUR_MAPPING_NAME',
        version: '',
        schemaName: 'AYA schema',
        sourceUrl: 'https://example.org/aya.jsonld',
      },
    })
    const projectPart = wrapper.find('#statusbar-project')

    expect(reads(projectPart)).toBe('Project: AYA schema · Switch project · Exit RDF')
    expect(await tipOf(projectPart)).toContain('From: https://example.org/aya.jsonld')
  })

  it('exits the RDF workflow for the home page, keeping the project', async () => {
    const { wrapper, project } = mountBar({ project: { name: 'AYA mapping' } })
    const exit = vi.spyOn(project, 'exitWorkflow')

    await wrapper.get('#statusbar-exit').trigger('click')

    // App.vue asks about the store on the way, and leaves the workflow once
    // the home page shows: the button only goes there.
    expect(router.push).toHaveBeenCalledWith('/')
    expect(exit).not.toHaveBeenCalled()
    expect(project.project).toEqual({ name: 'AYA mapping' })
  })

  describe('the notice beside Exit RDF', () => {
    beforeEach(() => {
      route.path = '/rdf'
    })

    it('says how to leave the workflow, in the mapping suggestions\' callout', async () => {
      const { wrapper } = mountBar()
      useWorkflowsStore().showExitNotice()
      await flushPromises()

      const notice = wrapper.find('.statusbar-exit .suggestion-coachmark')
      expect(notice.exists()).toBe(true)
      expect(notice.classes()).toContain('is-end')
      expect(notice.find('.coachmark-title').text()).toBe("This is the RDF workflow's home")
      expect(notice.find('.coachmark-body').text()).toBe(
        "To leave the workflow and go back to Flyover's home page, click Exit RDF."
      )
    })

    it('stays away once the user clicked "Got it"', async () => {
      const { wrapper } = mountBar()
      const workflows = useWorkflowsStore()
      workflows.showExitNotice()
      await flushPromises()

      await wrapper.get('.statusbar-exit .coachmark-confirm').trigger('click')

      expect(wrapper.find('.suggestion-coachmark').exists()).toBe(false)
      workflows.showExitNotice()
      await flushPromises()
      expect(wrapper.find('.suggestion-coachmark').exists()).toBe(false)
    })

    it('goes once the user moves on to a step, to show again next time', async () => {
      const { wrapper } = mountBar()
      const workflows = useWorkflowsStore()
      workflows.showExitNotice()
      await flushPromises()

      route.path = '/ingest'
      await flushPromises()

      expect(wrapper.find('.suggestion-coachmark').exists()).toBe(false)
      workflows.showExitNotice()
      expect(workflows.exitNotice).toBe(true)
    })
  })

  describe('on the home page', () => {
    // The tab is in no workflow there, but what a user left is still loaded:
    // the strip says so, and leads back to it.
    const AYA_STORE = {
      kind: 'rdf-store',
      repository: 'aya',
      url: 'http://rdf-store:7200/repositories/aya',
      source: 'project',
      note: '',
    }
    const AYA = { name: 'AYA mapping', version: '1.0.0', targetStandard: 'rdf' }
    // As after "Exit RDF" with a project open and its store kept running.
    const LEFT_A_PROJECT = {
      project: AYA,
      store: AYA_STORE,
      route: 'project',
      serverWorkflow: 'rdf',
      lastWorkflow: 'rdf',
    }

    function mountHome(state = {}) {
      return mountBar({ ready: true, ...state })
    }

    beforeEach(() => {
      route.path = '/'
      route.meta = {}
    })

    it('asks for a workflow when nothing was used yet', () => {
      const { wrapper } = mountHome()

      expect(reads(wrapper)).toBe('Home · Choose a workflow to begin')
      expect(wrapper.find('#statusbar-home').exists()).toBe(true)
      expect(wrapper.find('#statusbar-store').exists()).toBe(false)
      expect(wrapper.find('#statusbar-resume').exists()).toBe(false)
      expect(wrapper.find('#statusbar-project').exists()).toBe(false)
      expect(wrapper.find('#statusbar-exit').exists()).toBe(false)
    })

    it('does not wait for a store, whatever the server says', () => {
      const { wrapper } = mountHome({
        storeStatus: { state: 'waiting', reason: '', checking: false },
      })

      expect(reads(wrapper)).toBe('Home · Choose a workflow to begin')
    })

    it('says nothing yet while the server has not answered', () => {
      const { wrapper } = mountBar({ ready: false })

      expect(reads(wrapper)).toBe('Home')
    })

    it('says which store and project are still loaded, and leads back to their workflow', async () => {
      const { wrapper } = mountHome(LEFT_A_PROJECT)

      expect(reads(wrapper.find('#statusbar-store'))).toBe(
        'Home · RDF store · aya · Connection to the store: Connected'
      )
      expect(wrapper.find('#statusbar-home').text()).toBe('Home')
      expect(wrapper.find('#statusbar-store .statusbar-dot').classes()).toContain('is-reachable')
      expect(reads(wrapper.find('#statusbar-resume'))).toBe(
        'Project: AYA mapping · v1.0.0 · Continue in RDF'
      )
      expect(wrapper.text()).not.toContain('Choose a workflow to begin')
      expect(await tipOf(wrapper.find('#statusbar-store'))).toBe(
        "http://rdf-store:7200/repositories/aya\nNamed by the open project's map."
      )
      expect(await tipOf(wrapper.find('#statusbar-resume'))).toBe(
        'The project this browser remembers. Continue in RDF to go on with it, or to choose another.'
      )
    })

    it('says there too when the store still loaded is not the configured one', () => {
      const { wrapper } = mountHome({
        ...LEFT_A_PROJECT,
        store: {
          ...AYA_STORE,
          mapEndpoint: 'http://localhost:7200/repositories/aya',
          mismatch: 'repository',
        },
      })

      expect(reads(wrapper.find('#statusbar-store'))).toBe(
        'Home · RDF store · aya Not the configured repository · Connection to the store: Connected'
      )
    })

    it("leaves the workflow's own controls to the workflow", () => {
      const { wrapper } = mountHome({
        ...LEFT_A_PROJECT,
        storeStatus: { state: 'unreachable', reason: 'The store does not answer.', checking: false },
      })

      // The store is named, with where it stands; its datasets are the
      // workflow's.
      expect(wrapper.find('#statusbar-connection').text()).toMatch(/Not connected$/)
      expect(wrapper.find('#statusbar-store-button').exists()).toBe(false)
      expect(wrapper.find('#statusbar-switch').exists()).toBe(false)
      expect(wrapper.find('#statusbar-exit').exists()).toBe(false)
      expect(wrapper.find('#statusbar-project').exists()).toBe(false)
    })

    it('goes back into the workflow through the pop-up, as its tile does', async () => {
      const { wrapper, project } = mountHome(LEFT_A_PROJECT)

      await wrapper.find('#statusbar-continue').trigger('click')

      expect(project.picker).toEqual({
        open: true,
        mode: 'enter',
        workflow: 'rdf',
        target: '/rdf',
      })
      expect(router.push).not.toHaveBeenCalled()
    })

    it('says a workflow was left without a project', async () => {
      const { wrapper } = mountHome({
        route: 'standard',
        serverWorkflow: 'rdf',
        lastWorkflow: 'rdf',
      })

      expect(reads(wrapper.find('#statusbar-store'))).toBe(
        'Home · RDF store · userRepo · Connection to the store: Connected'
      )
      expect(reads(wrapper.find('#statusbar-resume'))).toBe('No project · Continue in RDF')
      expect(await tipOf(wrapper.find('#statusbar-resume'))).toBe(
        'This browser remembers no project. Continue in RDF to go on without one, or to choose one.'
      )
    })

    it('names the remembered project when the server no longer works on a store', () => {
      // A server that restarted without its state: nobody has chosen yet.
      const { wrapper } = mountHome({
        project: AYA,
        lastWorkflow: 'rdf',
        storeStatus: { state: 'waiting', reason: '', checking: false },
      })

      expect(reads(wrapper)).toBe('Home Project: AYA mapping · v1.0.0 · Continue in RDF')
      expect(wrapper.find('#statusbar-store').exists()).toBe(false)
    })

    it('leads back to the workflow of a project remembered from before the browser kept the last one', () => {
      const { wrapper } = mountHome({ project: AYA })

      expect(reads(wrapper.find('#statusbar-resume'))).toBe(
        'Project: AYA mapping · v1.0.0 · Continue in RDF'
      )
    })

    it("leads back to the workflow the server's choice is for, in a browser that knows nothing", () => {
      const { wrapper } = mountHome({ route: 'standard', serverWorkflow: 'rdf' })

      expect(reads(wrapper.find('#statusbar-resume'))).toBe('No project · Continue in RDF')
    })

    it('offers no project that is for another workflow than the one to go on with', () => {
      const { wrapper } = mountHome({
        project: { ...AYA, targetStandard: 'omop' },
        lastWorkflow: 'rdf',
      })

      expect(reads(wrapper.find('#statusbar-resume'))).toBe('No project · Continue in RDF')
    })

    it('leads nowhere when the last workflow is not one that is built', () => {
      const { wrapper } = mountHome({ lastWorkflow: 'omop' })

      expect(reads(wrapper)).toBe('Home · Choose a workflow to begin')
      expect(wrapper.find('#statusbar-resume').exists()).toBe(false)
    })
  })
})
