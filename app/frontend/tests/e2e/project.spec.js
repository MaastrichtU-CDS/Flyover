import { test, expect } from '@playwright/test'
import fs from 'node:fs/promises'
import { DEFAULT_MAPPING_JSONLD, runIngestFlow } from './helpers/ingest.js'

// Projects: the home page that offers the workflows, the pop-up that asks
// for the project as a tab enters the RDF workflow, the status bar above the
// steps (with Exit RDF), switching and leaving, and a step's map upload that
// belongs to a project. Unlike the other specs, this one answers the pop-up
// itself, so it uses Playwright's own `test` rather than the shared fixture.
//
// The Centre A example map names localhost's userRepo as its endpoint,
// which Flyover reads as its configured store: opening it keeps the stack's
// store, so the specs that follow find their data where they expect it.

const CENTRE_A = 'Centre A - English Hospital Mapping'
const OTHER = 'E2E other project mapping'

const picker = (page) => page.getByRole('dialog', { name: 'Choose a project' })
const statusBar = (page) => page.locator('#project-status-bar')
const heading = (page) => page.locator('h1').first()
// How far down the page an element's top edge is, however far the page has
// scrolled.
const top = (locator) =>
  locator.evaluate((element) => element.getBoundingClientRect().top + window.scrollY)
// The id of the element on top at a point of the window.
const elementAt = (page, x, y) =>
  page.evaluate(([left, down]) => document.elementFromPoint(left, down)?.id, [x, y])

async function centreA() {
  return JSON.parse(await fs.readFile(DEFAULT_MAPPING_JSONLD, 'utf8'))
}

// A map of another project: another schema, so another project.
async function otherProject() {
  const map = await centreA()
  map.name = OTHER
  map.version = '2.0.0'
  map.schema = { ...map.schema, '@id': 'schema:e2e-other/v1', name: 'E2E other schema' }
  return map
}

// A map whose endpoint names a store on another server than the stack's.
async function onAnotherServer(host) {
  const map = await centreA()
  map.endpoint = `http://${host}:7200/repositories/aya/statements`
  return map
}

// The server the test stack lets a map name (docker-compose.test.yml sets
// FLYOVER_ALLOWED_STORE_HOSTS); no store answers there, and none has to.
const ALLOWED_STORE_HOST = 'allowed-store.test'

function asFile(map, name) {
  return { name, mimeType: 'application/ld+json', buffer: Buffer.from(JSON.stringify(map)) }
}

// The pop-up opens on its choices; opening a project then asks for the map.
async function openFromPicker(page, map, name) {
  await picker(page).getByRole('button', { name: /^Open a project/ }).click()
  await picker(page).locator('input[type="file"]').setInputFiles(asFile(map, name))
}

async function uploadOnDescribeLanding(page, map, name) {
  await page.locator('input[type="file"]').first().setInputFiles(asFile(map, name))
  await page.getByRole('button', { name: /Upload Semantic Map/i }).click()
}

test.describe('Projects', () => {
  test.afterEach(async ({ request }) => {
    // Leave the stack without a project for the specs that follow.
    await request.delete('/api/v1/project')
  })

  test('the home page offers the workflows and asks nothing', async ({ page }) => {
    await page.goto('/')

    await expect(heading(page)).toContainText('Welcome to Flyover')
    for (const tile of ['#rdf-card', '#omop-card', '#csv-card']) {
      await expect(page.locator(tile)).toBeVisible()
    }
    await expect(page.locator('.nav-step .step-text')).toHaveText(['RDF', 'OMOP', 'CSV'])
    // RDF's knowledge graph is served and drawn.
    const graph = page.locator('#rdf-card img')
    await expect(graph).toHaveAttribute('src', '/static/icons/knowledge-graph.svg')
    await expect.poll(() => graph.evaluate((img) => img.naturalWidth)).toBeGreaterThan(0)
    await expect(page.locator('#omop-card img')).toHaveAttribute('alt', 'OHDSI logo')
    await expect(page.locator('#omop-card')).toContainText('Flyover is not affiliated with OHDSI')
    await expect(page.locator('#omop-card .workflow-note a')).toHaveAttribute(
      'href',
      'https://www.ohdsi.org/'
    )
    // What else the strip says depends on what the stack was left with: see
    // "the home page says what is still loaded" below.
    await expect(statusBar(page).locator('#statusbar-home')).toContainText('Home')
    await expect(picker(page)).toHaveCount(0)

    // The workflows still under development say so, from a tile or the bar.
    await page.locator('#omop-card').click()
    const soon = page.getByRole('dialog', { name: 'The OMOP workflow' })
    await expect(soon).toContainText('This workflow is under development.')
    await soon.getByRole('button', { name: 'Close' }).click()
    await expect(soon).toBeHidden()
    await page.locator('#csv-workflow-step').click()
    await expect(page.getByRole('dialog', { name: 'The CSV workflow' })).toBeVisible()
    await expect(page).toHaveURL(/\/$/)
  })

  test('the RDF tile asks for the project on the home page, and goes on after the choice', async ({
    page,
    context,
  }) => {
    await page.goto('/')
    await page.locator('#rdf-card').click()
    const dialog = picker(page)
    await expect(dialog).toBeVisible()
    // Nothing opens before the choice.
    await expect(page).toHaveURL(/\/$/)
    await expect(heading(page)).toContainText('Welcome to Flyover')
    await expect(dialog).toContainText('standard RDF flow')
    await expect(dialog).toContainText("Flyover's configured RDF store")
    await expect(dialog).toContainText(/repository\s+userRepo/)
    await expect(dialog.getByRole('button', { name: /Create a JSON-LD/ })).toBeDisabled()
    await expect(dialog).toContainText('Under development')

    await dialog.getByRole('button', { name: 'Cancel' }).click()
    await expect(dialog).toBeHidden()
    await expect(page).toHaveURL(/\/$/)

    // The start button asks too; the choice goes on to the RDF landing.
    await page.locator('#home-start').click()
    await expect(dialog).toBeVisible()
    await dialog.getByRole('button', { name: 'Continue without a project' }).click()
    await expect(dialog).toBeHidden()
    await expect(page).toHaveURL(/\/rdf$/)
    await expect(heading(page)).toHaveText('Flyover × RDF')
    await expect(page.locator('.hero-section p')).toHaveText(
      'Transform your data into Resource Description Framework (RDF) triples through our guided four-step process'
    )
    await expect(page.locator('#rdf-home-step')).toHaveText('Home')
    await expect(page.locator('#ingest-step')).toBeVisible()
    await expect(statusBar(page)).toContainText('No project')
    await expect(statusBar(page)).toContainText(/RDF store\s*·\s*userRepo/)
    await expect(statusBar(page).locator('.statusbar-dot')).toHaveClass(/is-reachable/)
    await expect(statusBar(page).locator('#statusbar-connection')).toHaveText(/Connected$/)

    // The choice lasts for the tab: a reload does not ask again...
    await page.reload()
    await expect(statusBar(page)).toContainText('No project')
    await expect(picker(page)).toHaveCount(0)
    // ...but a new tab that comes by a link to a step asks, the step waiting.
    const otherTab = await context.newPage()
    await otherTab.goto('/describe')
    await expect(picker(otherTab)).toBeVisible()
    await expect(otherTab.locator('.store-wait')).toContainText('Waiting for a project choice')
  })

  test('leaving RDF asks whether to keep the RDF store running, the Back button too', async ({
    page,
  }) => {
    // The stack's real store keeps running for the specs that follow: the
    // stop is answered here, as the server would.
    let stops = 0
    await page.route('**/api/v1/project/store-stop', async (route) => {
      stops += 1
      await route.fulfill({
        json: { state: 'stopped', reachable: false, reason: '', managed: true },
      })
    })
    await page.goto('/')
    await page.locator('#rdf-card').click()
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    await expect(page).toHaveURL(/\/rdf$/)
    const question = page.getByRole('dialog', { name: 'Leave the RDF workflow?' })

    // The Back button asks; Stay keeps the user in the workflow.
    await page.goBack()
    await expect(question).toBeVisible()
    await expect(question).toContainText('Do you want to keep the RDF store running')
    await expect(question).toContainText('Once stopped, the RDF store cannot be queried')
    await question.getByRole('button', { name: 'Stay' }).click()
    await expect(question).toBeHidden()
    await expect(page).toHaveURL(/\/rdf$/)
    await expect(heading(page)).toHaveText('Flyover × RDF')

    // Exit RDF asks too; stopping the store goes home.
    await statusBar(page).getByRole('button', { name: 'Exit RDF' }).click()
    await question.getByRole('button', { name: 'Stop the RDF store' }).click()
    await expect(question).toBeHidden()
    await expect(page).toHaveURL(/\/$/)
    expect(stops).toBe(1)
  })

  test('Home inside RDF points to Exit RDF, until the user clicks "Got it"', async ({ page }) => {
    await page.goto('/rdf')
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    await expect(picker(page)).toBeHidden()

    await page.locator('#ingest-step').click()
    await page.locator('#rdf-home-step').click()
    await expect(page).toHaveURL(/\/rdf$/)
    const notice = statusBar(page).locator('.statusbar-exit .suggestion-coachmark')
    await expect(notice).toBeVisible()
    await expect(notice).toContainText("This is the RDF workflow's home")
    await expect(notice).toContainText('click Exit RDF')

    // Moving on hides it; it shows again from Home, until acknowledged.
    await page.locator('#ingest-step').click()
    await expect(notice).toHaveCount(0)
    await page.locator('#rdf-home-step').click()
    await expect(notice).toBeVisible()
    await notice.getByRole('button', { name: 'Got it' }).click()
    await expect(notice).toHaveCount(0)

    await page.locator('#ingest-step').click()
    await page.locator('#rdf-home-step').click()
    await expect(page).toHaveURL(/\/rdf$/)
    await expect(heading(page)).toHaveText('Flyover × RDF')
    await expect(notice).toHaveCount(0)
  })

  test('Exit RDF goes home; entering again offers the remembered project first', async ({
    page,
  }) => {
    await page.goto('/rdf')
    await openFromPicker(page, await centreA(), 'mapping_centre_a.jsonld')
    await expect(statusBar(page)).toContainText(CENTRE_A)

    await statusBar(page).getByRole('button', { name: 'Exit RDF' }).click()
    // Flyover runs this stack's store, so leaving asks about it.
    await page
      .getByRole('dialog', { name: 'Leave the RDF workflow?' })
      .getByRole('button', { name: 'Keep it running' })
      .click()
    await expect(page).toHaveURL(/\/$/)
    // The home page says what is still loaded: the store, and the project.
    await expect(statusBar(page).locator('#statusbar-store')).toHaveText(
      /Home\s*·\s*RDF store\s*·\s*userRepo/
    )
    await expect(statusBar(page).locator('#statusbar-resume')).toHaveText(
      new RegExp(`Project:\\s*${CENTRE_A}\\s*·\\s*v1\\.0\\.0\\s*·\\s*Continue in RDF`)
    )
    await expect(page.locator('#rdf-last-used')).toHaveText(
      new RegExp(`Last used\\s*·\\s*${CENTRE_A}\\s*·\\s*v1\\.0\\.0`)
    )
    // Leaving the workflow keeps the project open on the server.
    let server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project.name).toBe(CENTRE_A)

    await page.locator('#rdf-card').click()
    const remembered = picker(page).getByRole('button', { name: `Continue with ${CENTRE_A}` })
    await expect(remembered).toContainText('The project this browser remembers')
    await expect(remembered).toContainText(new RegExp(`${CENTRE_A}\\s*·\\s*v1\\.0\\.0`))
    await remembered.click()
    await expect(picker(page)).toBeHidden()
    await expect(page).toHaveURL(/\/rdf$/)
    await expect(statusBar(page)).toContainText(new RegExp(`Project:\\s*${CENTRE_A}`))
    server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project.name).toBe(CENTRE_A)
  })

  test('the home page says what is still loaded, and leads back to it', async ({ page }) => {
    // Work in the RDF workflow's standard flow, then leave it for the home page.
    await page.goto('/rdf')
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    await statusBar(page).getByRole('button', { name: 'Exit RDF' }).click()
    await page
      .getByRole('dialog', { name: 'Leave the RDF workflow?' })
      .getByRole('button', { name: 'Keep it running' })
      .click()
    await expect(page).toHaveURL(/\/$/)

    // The strip names the store still in use, where it stands, and the way back.
    await expect(statusBar(page).locator('#statusbar-store')).toHaveText(
      /Home\s*·\s*RDF store\s*·\s*userRepo\s*·[\s\S]*Connected/
    )
    await expect(statusBar(page).locator('#statusbar-resume')).toHaveText(
      /No project\s*·\s*Continue in RDF/
    )
    await expect(statusBar(page)).not.toContainText('Choose a workflow to begin')
    // The workflow's own controls stay in the workflow.
    await expect(statusBar(page).getByRole('button', { name: 'Exit RDF' })).toHaveCount(0)
    await expect(statusBar(page).locator('#statusbar-store-button')).toHaveCount(0)

    // The tile of the workflow last used says so, in a mark behind it: as
    // wide as the tile, and showing above it.
    const mark = page.locator('#rdf-last-used')
    const tile = page.locator('#rdf-card')
    await expect(mark).toHaveText('Last used')
    await expect(page.locator('.workflow-last-used')).toHaveCount(1)
    const markBox = await mark.boundingBox()
    const tileBox = await tile.boundingBox()
    expect(markBox.y).toBeLessThan(tileBox.y)
    expect(markBox.y + markBox.height).toBeGreaterThanOrEqual(tileBox.y)
    expect(markBox.x).toBeCloseTo(tileBox.x, 0)
    expect(markBox.width).toBeCloseTo(tileBox.width, 0)
    // Where the two overlap the tile lies on top, as over a card behind it.
    const middle = tileBox.x + tileBox.width / 2
    expect(await elementAt(page, middle, tileBox.y - 5)).toBe('rdf-last-used')
    expect(await elementAt(page, middle, tileBox.y + 5)).toBe('rdf-card')
    // It is the tile's own: it lifts with the tile under the pointer.
    const [tileAtRest, markAtRest] = [await top(tile), await top(mark)]
    await tile.hover()
    await expect.poll(() => top(tile)).toBeCloseTo(tileAtRest - 5, 1)
    expect(await top(mark)).toBeCloseTo(markAtRest - 5, 1)
    await page.mouse.move(0, 0)

    await statusBar(page).getByRole('button', { name: 'Continue in RDF' }).click()
    await expect(picker(page)).toBeVisible()
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    await expect(page).toHaveURL(/\/rdf$/)
    await expect(heading(page)).toHaveText('Flyover × RDF')
  })

  test('a map that names a store on a server the installation does not allow is refused', async ({
    page,
  }) => {
    await page.goto('/rdf')
    await openFromPicker(page, await onAnotherServer('elsewhere.test'), 'elsewhere.jsonld')

    const errors = picker(page).locator('.project-picker-errors')
    await expect(errors).toContainText(
      "This installation does not allow the store the map's endpoint names."
    )
    await expect(errors).toContainText('add elsewhere.test to FLYOVER_ALLOWED_STORE_HOSTS')
    // Nothing opened, in the browser or on the server.
    await expect(picker(page)).toBeVisible()
    const server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project).toBe(null)
    expect(server.store.repository).toBe('userRepo')
  })

  test('a map that names a store on an allowed server asks before the data goes there', async ({
    page,
  }) => {
    const map = await onAnotherServer(ALLOWED_STORE_HOST)
    const check = await (
      await page.request.post('/api/v1/project/check', { data: { mapping: map } })
    ).json()
    test.skip(
      !check.valid,
      `This stack does not allow a store on ${ALLOWED_STORE_HOST} (docker-compose.test.yml does).`
    )
    expect(check.store.external).toBe(true)

    await page.goto('/rdf')
    await openFromPicker(page, map, 'allowed.jsonld')

    // A new browser holds no map to replace: the question is only about
    // where the data would go.
    const dialog = picker(page)
    const warning = dialog.locator('.external-store-warning')
    await expect(warning).toContainText(
      `This RDF store is on another server: ${ALLOWED_STORE_HOST}:7200`
    )
    await expect(warning).toContainText(`are sent to ${ALLOWED_STORE_HOST}:7200`)
    await expect(dialog.getByRole('button', { name: 'Download the current map' })).toHaveCount(0)
    await expect(
      dialog.getByRole('button', { name: `Open the project on ${ALLOWED_STORE_HOST}:7200` })
    ).toBeVisible()
    let server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project).toBe(null)

    // Going back opens nothing.
    await dialog.getByRole('button', { name: 'Back', exact: true }).click()
    await expect(warning).toHaveCount(0)
    server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project).toBe(null)
    expect(server.store.repository).toBe('userRepo')
  })

  test('an opened project shows in the status bar and survives a reload', async ({ page }) => {
    await page.goto('/describe')
    await openFromPicker(page, await centreA(), 'mapping_centre_a.jsonld')

    // The step page opens once the project's store answers, and says so.
    await expect(heading(page)).toContainText('Data Description')
    await expect(statusBar(page)).toContainText(
      new RegExp(`Project:\\s*${CENTRE_A}\\s*·\\s*v1\\.0\\.0`)
    )
    await expect(page.locator('.alert-success')).toContainText('Flyover now works on the project')
    // The example map says it targets RDF, so Flyover assumes nothing.
    await expect(page.locator('.alert-success')).not.toContainText('names no target standard')
    // The map names localhost, which Flyover reads as its configured store:
    // the hover shows it at the address users know, in the tiles' tooltip.
    await statusBar(page).locator('#statusbar-store .hover-tip').first().hover()
    await expect(statusBar(page).locator('[role="tooltip"]')).toHaveText(
      'http://localhost:7200/repositories/userRepo'
    )

    await page.reload()
    await expect(picker(page)).toHaveCount(0)
    await expect(statusBar(page)).toContainText(CENTRE_A)
    const server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project.name).toBe(CENTRE_A)
    expect(server.store.repository).toBe('userRepo')
  })

  test('a map that names no target standard opens as RDF, and says so', async ({ page }) => {
    const map = await centreA()
    delete map.targetStandard
    await page.goto('/describe')
    await openFromPicker(page, map, 'mapping_centre_a.jsonld')

    await expect(page.locator('.alert-success')).toContainText(
      'Its JSON-LD names no target standard, so Flyover takes it as an RDF project'
    )
    const server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project.targetStandard).toBe('rdf')
    expect(server.project.targetStandardDeclared).toBe(false)
  })

  test('switching asks first and offers the download; leaving goes back to the standard flow', async ({
    page,
  }) => {
    await page.goto('/rdf')
    await openFromPicker(page, await centreA(), 'mapping_centre_a.jsonld')
    await expect(statusBar(page)).toContainText(CENTRE_A)

    await statusBar(page).getByRole('button', { name: 'Switch project' }).click()
    const dialog = picker(page)
    await expect(dialog.getByRole('button', { name: 'Cancel' })).toBeVisible()
    await openFromPicker(page, await otherProject(), 'other.jsonld')
    await expect(dialog).toContainText(new RegExp(`Open ${OTHER}\\s*·\\s*v2\\.0\\.0\\s*\\?`))
    await expect(dialog).toContainText('It replaces the open project')

    const [download] = await Promise.all([
      page.waitForEvent('download'),
      dialog.getByRole('button', { name: 'Download the current map' }).click(),
    ])
    expect(download.suggestedFilename()).toBe('mapping_centre_a.jsonld')

    await dialog.getByRole('button', { name: 'Open the project' }).click()
    await expect(statusBar(page)).toContainText(OTHER)

    await statusBar(page).getByRole('button', { name: 'Switch project' }).click()
    await dialog.getByRole('button', { name: 'Continue without a project' }).click()
    await expect(dialog).toContainText(`Leave ${OTHER}?`)
    await expect(dialog).toContainText('standard RDF flow')
    await dialog.getByRole('button', { name: 'Leave the project' }).click()
    await expect(statusBar(page)).toContainText('No project')
    const server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project).toBe(null)
  })

  test("a step upload of another project's map asks, and keeping sets it aside", async ({
    page,
  }) => {
    test.setTimeout(240_000)
    await page.goto('/rdf')
    await openFromPicker(page, await centreA(), 'mapping_centre_a.jsonld')
    await expect(statusBar(page)).toContainText(CENTRE_A)

    await runIngestFlow(page)
    // The landing knows the project's map, and which of its data sources the
    // store holds.
    const held = page.locator('.held-map')
    await expect(held).toContainText("Continue with the project's semantic map")
    await expect(held.locator('.held-map-name')).toHaveText(
      `${CENTRE_A} · v1.0.0 (mapping_centre_a.jsonld)`
    )
    await expect(held.locator('.sources-ready')).toHaveText(
      /ready to\s+describe:\s+(.*,\s+)?synthetic_english_150\s*$/
    )
    await uploadOnDescribeLanding(page, await otherProject(), 'other.jsonld')

    const question = page.getByRole('dialog', { name: new RegExp(`Switch to ${OTHER}`) })
    await expect(question).toBeVisible()
    await question.getByRole('button', { name: `Keep going with ${CENTRE_A}` }).click()
    await expect(page.locator('.alert-dismissible.alert-info')).toContainText(
      'The upload was set aside'
    )
    await expect(statusBar(page)).toContainText(CENTRE_A)
  })

  test('without a project, a step upload offers to open the map as one', async ({ page }) => {
    test.setTimeout(240_000)
    await page.goto('/rdf')
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    // The tab is in the workflow once the server has the choice; a page
    // loaded before that asks again.
    await expect(picker(page)).toBeHidden()

    await runIngestFlow(page)
    await uploadOnDescribeLanding(page, await centreA(), 'mapping_centre_a.jsonld')

    const offer = page.getByRole('dialog', { name: /as a project\?$/ })
    await expect(offer).toContainText('standard RDF flow')
    await offer.getByRole('button', { name: 'Open as the project' }).click()
    await expect(statusBar(page)).toContainText(CENTRE_A)
    // The landing now goes on with the project's map.
    await expect(page.locator('.held-map')).toContainText(
      "Continue with the project's semantic map"
    )
    await expect(
      page.getByRole('button', { name: 'Describe your data with this map' })
    ).toBeEnabled()
    await expect(page.getByRole('button', { name: /^\s*Skip\s*$/ })).toHaveCount(0)
  })

  test('before anyone chooses, the strip and the step page wait for a project choice', async ({
    page,
  }) => {
    await page.goto('/describe')
    await expect(picker(page)).toBeVisible()
    await expect(statusBar(page).locator('#statusbar-store')).toHaveText(
      /Waiting for a project choice/
    )
    await expect(page.locator('.store-wait')).toContainText('Waiting for a project choice')

    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()
    await expect(page.locator('h1').first()).toContainText('Data Description')
    await expect(statusBar(page).locator('#statusbar-connection')).toHaveText(/Connected$/)
  })

  test('a step page waits while the store starts, and opens once it answers', async ({
    page,
  }) => {
    // The stack's store runs already: the server's answers say it starts
    // until the test lets it answer.
    let state = 'starting'
    await page.route('**/api/v1/project/store-status', async (route) => {
      const response = await route.fetch()
      const body = await response.json()
      await route.fulfill({ response, json: { ...body, state, reachable: state === 'reachable' } })
    })
    await page.goto('/describe')
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()

    await expect(picker(page)).toBeHidden()
    await expect(page.locator('.store-wait')).toContainText('Starting the RDF store')
    await expect(statusBar(page).locator('#statusbar-connection')).toContainText('Starting')
    await expect(statusBar(page).locator('.statusbar-dot')).toHaveClass(/is-starting/)

    state = 'reachable'
    await expect(page.locator('h1').first()).toContainText('Data Description')
    await expect(page.locator('.store-wait')).toHaveCount(0)
    await expect(statusBar(page).locator('#statusbar-connection')).toHaveText(/Connected$/)
  })

  test('a store someone stopped waits for Start, on the page and in the strip', async ({
    page,
  }) => {
    // The stack's store runs: the server's answers say it was stopped until
    // the user asks to start it.
    let state = 'stopped'
    let store = null
    await page.route('**/api/v1/project/store-status', async (route) => {
      const response = await route.fetch()
      const body = await response.json()
      store = body.store
      const reason = state === 'stopped' ? 'The RDF store is not running: it was stopped.' : ''
      await route.fulfill({
        response,
        json: { ...body, state, reachable: state === 'reachable', reason },
      })
    })
    await page.route('**/api/v1/project/store-start', (route) => {
      state = 'starting'
      return route.fulfill({ json: { state, reachable: false, reason: '', store } })
    })
    await page.goto('/describe')
    await picker(page).getByRole('button', { name: 'Continue without a project' }).click()

    const notice = page.locator('.store-wait')
    await expect(notice).toContainText('The RDF store is not running')
    await expect(statusBar(page).locator('#statusbar-connection')).toContainText('Stopped')
    await expect(statusBar(page).locator('#statusbar-start')).toBeVisible()

    await notice.getByRole('button', { name: 'Start the RDF store' }).click()
    await expect(notice).toContainText('Starting the RDF store')
    await expect(statusBar(page).locator('#statusbar-start')).toHaveCount(0)

    state = 'reachable'
    await expect(page.locator('h1').first()).toContainText('Data Description')
  })

  test('a JSON-LD for another workflow opens nothing, and offers to switch', async ({ page }) => {
    const omop = await otherProject()
    omop.targetStandard = 'omop'
    await page.goto('/rdf')
    await openFromPicker(page, omop, 'omop.jsonld')

    const dialog = picker(page)
    await expect(dialog).toContainText('This JSON-LD is for the OMOP workflow')
    await expect(dialog).toContainText('targets the OMOP common data model')
    // OMOP is under development: switching shows its note.
    await dialog.getByRole('button', { name: 'Switch to OMOP' }).click()
    const soon = page.getByRole('dialog', { name: 'The OMOP workflow' })
    await expect(soon).toContainText('This workflow is under development.')
    await soon.getByRole('button', { name: 'Close' }).click()
    await dialog.getByRole('button', { name: 'Choose a different JSON-LD' }).click()
    await expect(dialog.locator('#project-map-url')).toBeVisible()

    const server = await (await page.request.get('/api/v1/project')).json()
    expect(server.project).toBe(null)
  })

  test('a web address on a site the installation does not allow is not read, and says why', async ({
    page,
  }) => {
    await page.goto('/rdf')
    const dialog = picker(page)

    await dialog.getByRole('button', { name: /^Open a project/ }).click()
    await expect(dialog.locator('#project-map-url-help')).toContainText(
      'Bitbucket, Codeberg, GitHub, GitLab or SourceHut'
    )

    // Flyover's own store, as a map's address: the server would be the one
    // to fetch it, so it reads only the sites on the installation's list.
    await dialog.locator('#project-map-url').fill('http://rdf-store:7200/rest/repositories')
    await dialog.getByRole('button', { name: 'Load' }).click()
    const errors = dialog.locator('.project-picker-errors')
    await expect(errors).toContainText(
      'Flyover reads maps from web addresses only on the sites this installation allows'
    )
    await expect(errors).toContainText('rdf-store is not one of them')
    await expect(errors).toContainText('add rdf-store to FLYOVER_ALLOWED_MAP_HOSTS')

    // Nor this machine itself.
    await dialog.locator('#project-map-url').fill('http://localhost:5000/static/no-such-map.jsonld')
    await dialog.getByRole('button', { name: 'Load' }).click()
    await expect(errors).toContainText('localhost is not one of them')
    await expect(statusBar(page)).toContainText('No project')
  })
})
