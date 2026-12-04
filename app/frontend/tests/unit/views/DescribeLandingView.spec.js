import { mount, flushPromises } from '@vue/test-utils'
import { describe, it, expect, vi, beforeEach } from 'vitest'
import { ref } from 'vue'
import { setActivePinia, createPinia } from 'pinia'

// Uploading a semantic map on the describe landing page starts the
// describe flow over: the fields are rebuilt from the uploaded map, so the
// suggestion review marks of the previous run must go with them.

vi.mock('@/services/api', () => ({
  default: { get: vi.fn(), post: vi.fn() },
}))

vi.mock('@/lib/db', () => ({
  saveData: vi.fn(async () => {}),
  getData: vi.fn(async () => null),
}))

vi.mock('@/composables/useNavigation', () => ({
  useNavigation: () => ({
    dataExists: ref(true),
    refreshDataExists: vi.fn(async () => {}),
    stepStates: ref([]),
    currentStep: ref(null),
  }),
}))

import api from '@/services/api'
import * as db from '@/lib/db'
import { useProjectStore } from '@/stores/project'
import { useStatusStore } from '@/stores/status'
import { useSuggestionsStore } from '@/stores/suggestions'
import DescribeLandingView from '@/views/DescribeLandingView.vue'

const RouterLinkStub = {
  props: ['to'],
  template: '<a :href="String(to)"><slot /></a>',
}

function mountLanding() {
  return mount(DescribeLandingView, {
    global: { stubs: { RouterLink: RouterLinkStub } },
  })
}

const EMPTY_MAP = {
  '@context': { schema: 'mapping:schema/' },
  '@type': 'mapping:SemanticMapping',
  schema: { variables: { age_at_diagnosis: {} } },
  databases: {},
}

async function uploadMap(wrapper, map) {
  const file = new File([JSON.stringify(map)], 'mapping_template.jsonld', {
    type: 'application/ld+json',
  })
  const input = wrapper.find('input[type="file"]').element
  Object.defineProperty(input, 'files', { value: [file], configurable: true })
  await wrapper.find('input[type="file"]').trigger('change')
  await wrapper.find('form').trigger('submit')
  // The upload reads the file on a later task, then checks the map against
  // the open project and the schema: wait until it has finished (the
  // button stops saving, or its card goes once the map is in).
  await vi.waitFor(() => {
    const submit = wrapper.find('button[type="submit"]')
    expect(submit.exists() && submit.text().includes('Saving')).toBe(false)
  })
  await flushPromises()
}

describe('DescribeLandingView — uploading a semantic map', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    api.get.mockReset()
    api.post.mockReset()
    db.saveData.mockClear()
    api.get.mockResolvedValue({ data: { exists: true } })
    api.post.mockResolvedValue({ data: { valid: true, validation_warnings: [] } })
    // Without a project, kept so: the upload goes on as it always did.
    vi.spyOn(useProjectStore(), 'planUpload').mockResolvedValue({ go: true, opened: false })
  })

  it('forgets the previous run\'s suggestion reviews', async () => {
    // The user reviewed a suggestion, went back, and uploads the same map
    // again: the field is rebuilt empty, so "reviewed" must not survive.
    const store = useSuggestionsStore()
    store.setPhase('variables')
    store.markApplied('db_age')
    store.markUserTouched('db_age')
    expect(store.isTouched('db_age')).toBe(true)

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)

    // The map was saved, then the marks were reset and persisted empty.
    expect(db.saveData).toHaveBeenCalledWith(
      'metadata',
      expect.objectContaining({ key: 'semantic_map' }),
    )
    expect(store.isTouched('db_age')).toBe(false)
    expect(store.isApplied('db_age')).toBe(false)
    const savedMarks = db.saveData.mock.calls
      .map((c) => c[1])
      .filter((row) => row.key === 'suggestion_marks_variables')
      .at(-1)
    expect(savedMarks).toMatchObject({ applied: [], touched: [] })
  })

  it('keeps the reviews when the map fails validation', async () => {
    // Nothing was replaced, so the previous run's reviews still apply.
    api.post.mockResolvedValue({ data: { valid: false, validation_errors: [{ path: '$', message: 'bad' }] } })
    const store = useSuggestionsStore()
    store.setPhase('variables')
    store.markApplied('db_age')
    store.markUserTouched('db_age')

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)

    expect(store.isTouched('db_age')).toBe(true)
  })

  it("shows the map's warnings and keeps the upload card open for them", async () => {
    const mapWarning = {
      path: 'databases.db.tables.t.columns',
      message: "Table 't': columns 'a' and 'b' all map to the variable 'age'",
      suggestion: "Only column 'a' is annotated with it.",
    }
    api.post.mockResolvedValue({
      data: { valid: true, validation_warnings: [], map_warnings: [mapWarning] },
    })

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)

    // The map was opened all the same ...
    expect(db.saveData).toHaveBeenCalledWith(
      'metadata',
      expect.objectContaining({ key: 'semantic_map' }),
    )
    // ... and its warning shows in the card, which stays.
    expect(wrapper.find('form').exists()).toBe(true)
    expect(wrapper.find('.map-warnings').text()).toContain(mapWarning.message)
    expect(wrapper.find('.map-warnings').text()).toContain(mapWarning.suggestion)
  })

  it('closes the upload card when the map has no warnings', async () => {
    api.post.mockResolvedValue({
      data: { valid: true, validation_warnings: [], map_warnings: [] },
    })

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)

    expect(wrapper.find('form').exists()).toBe(false)
    expect(wrapper.find('.map-warnings').exists()).toBe(false)
  })
})

describe('DescribeLandingView — an upload and the open project', () => {
  let project

  beforeEach(() => {
    setActivePinia(createPinia())
    api.get.mockReset()
    api.post.mockReset()
    db.saveData.mockClear()
    api.get.mockResolvedValue({ data: { exists: true } })
    api.post.mockResolvedValue({ data: { valid: true, validation_warnings: [] } })
    project = useProjectStore()
    project.project = { name: 'AYA mapping', schemaId: 'schema:aya/v1' }
  })

  function savedMaps() {
    return db.saveData.mock.calls.map((c) => c[1]).filter((row) => row.key === 'semantic_map')
  }

  it('sets aside a map the user chose not to switch to', async () => {
    vi.spyOn(project, 'planUpload').mockResolvedValue({ go: false, opened: false })

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)
    // The file is read on a later task: wait for the upload to end.
    await vi.waitFor(() => expect(useStatusStore().messages).toHaveLength(1))

    expect(project.planUpload).toHaveBeenCalledWith(EMPTY_MAP, 'mapping_template.jsonld')
    expect(api.post).not.toHaveBeenCalledWith('/api/v1/validate-mapping', expect.anything())
    expect(savedMaps()).toEqual([])
    expect(useStatusStore().messages[0].text).toBe(
      'The upload was set aside: Flyover keeps working on AYA mapping.'
    )
  })

  it('lists why the open project cannot take the map', async () => {
    vi.spyOn(project, 'planUpload').mockResolvedValue({
      go: false,
      opened: false,
      invalid: {
        error: 'Flyover cannot use the store the map\'s endpoint names.',
        validation_errors: [{ path: 'endpoint', message: 'no /repositories/<name> part' }],
      },
    })

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)
    await vi.waitFor(() => expect(wrapper.find('.validation-errors').exists()).toBe(true))

    expect(wrapper.find('.validation-errors').text()).toContain('no /repositories/<name> part')
    expect(savedMaps()).toEqual([])
  })

  it('keeps the opened project\'s map, cleaned of absent columns, as its working copy', async () => {
    vi.spyOn(project, 'planUpload').mockResolvedValue({ go: true, opened: true, storeChanged: false })
    const adopt = vi.spyOn(project, 'adoptWorkingCopy').mockResolvedValue()
    const cleaned = { ...EMPTY_MAP, databases: { a: {} } }
    api.post.mockResolvedValue({
      data: { valid: true, validation_warnings: [], cleaned_mapping: cleaned },
    })

    const wrapper = mountLanding()
    await flushPromises()
    await uploadMap(wrapper, EMPTY_MAP)
    await vi.waitFor(() => expect(adopt).toHaveBeenCalled())
    await flushPromises()

    expect(adopt).toHaveBeenCalledWith(cleaned, { fileName: 'mapping_template.jsonld' })
    expect(savedMaps()).toEqual([])
    expect(wrapper.find('button.btn-primary').attributes('disabled')).toBeUndefined()
  })

  it('stops at a project store that holds no data yet', async () => {
    vi.spyOn(project, 'planUpload').mockResolvedValue({ go: true, opened: true, storeChanged: true })
    const wrapper = mountLanding()
    await flushPromises()
    api.get.mockResolvedValue({ data: { exists: false } })

    await uploadMap(wrapper, EMPTY_MAP)
    await vi.waitFor(() =>
      expect(useStatusStore().messages.at(-1)?.text).toContain('holds no data yet')
    )
    await flushPromises()

    expect(api.post).not.toHaveBeenCalledWith('/api/v1/validate-mapping', expect.anything())
    expect(wrapper.text()).toContain('No Data Found')
    expect(useStatusStore().messages.at(-1).text).toContain('holds no data yet')
  })
})
