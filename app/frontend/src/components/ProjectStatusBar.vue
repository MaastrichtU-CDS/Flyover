<script setup>
import { computed, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { storeToRefs } from 'pinia'
import HoverTip from '@/components/HoverTip.vue'
import StoreDatasetsMenu from '@/components/StoreDatasetsMenu.vue'
import SuggestionCoachmark from '@/components/SuggestionCoachmark.vue'
import { useCyclingDots } from '@/composables/useCyclingDots'
import { useWorkflowEntry } from '@/composables/useWorkflowEntry'
import { projectName, projectVersion, storeMismatch } from '@/lib/project'
import { workflowById } from '@/lib/workflows'
import { useProjectStore } from '@/stores/project'
import { useStoreDatasetsStore } from '@/stores/storeDatasets'
import { useWorkflowsStore } from '@/stores/workflows'

// The strip above the step bar: which store Flyover works on (and where it
// stands; a click on it opens its datasets), which project is open, and the
// way to switch. The workflow list names the workflow and its store.
// Where the store stands is asked again on every step, every minute while
// the tab is visible (see the project store), and on a click. Until someone
// chooses a project, or the workflow's standard flow, Flyover does not know
// which store the work is on, and the strip says it is waiting. Inside a
// workflow it offers to exit it, back to the home page.
//
// A project's map may name another place than the store the installation
// is set up with: another server, another repository, or an address on this
// machine that is not that store's. A small notice beside the store says
// so, with both addresses on hover.
//
// On the home page the tab is in no workflow, but what a user left is still
// loaded, and the strip says so: the store the server works on and where it
// stands, the project this browser remembers, and the way back into the
// workflow they are for. Only with nothing to go on with does it ask to
// choose a workflow.

const projectStore = useProjectStore()
const route = useRoute()
const router = useRouter()
const {
  ready,
  store,
  configuredStore,
  storeStatus,
  project,
  name,
  version,
  picker,
  route: chosen,
  serverWorkflow,
  resumeWorkflow,
  resumeProject,
} = storeToRefs(projectStore)
// While the datasets panel is open, the store's tooltip stays away from it.
const { open: datasetsOpen } = storeToRefs(useStoreDatasetsStore())

// The page belongs to a workflow (the RDF one), not to the home page.
const inWorkflow = computed(() => Boolean(route.meta?.workflow))

// Nobody has chosen what to work on: the server said so, or this tab's
// pop-up asks as it enters the workflow.
const waiting = computed(
  () =>
    storeStatus.value.state === 'waiting' ||
    (picker.value.open && picker.value.mode === 'enter')
)

// Leave the workflow for the home page. The tab leaves the workflow once it
// is there (see App.vue); the project stays remembered.
function exitWorkflow() {
  router.push('/')
}

// The notice beside Exit (see the workflows store): "Home" in the
// navigation bar shows it on the workflow's landing page, and it goes once
// the user moves on.
const workflows = useWorkflowsStore()
const { exitNotice } = storeToRefs(workflows)
const pageWorkflow = computed(() => workflowById(route.meta?.workflow))
const workflowName = computed(() => pageWorkflow.value?.label || '')
// On the home page, the store is the one of the workflow the server's
// choice is for.
const storeLabel = computed(
  () => (pageWorkflow.value || workflowById(serverWorkflow.value))?.storeLabel || 'Store'
)
watch(
  () => route.path,
  (path) => {
    if (exitNotice.value && path !== workflowById(route.meta?.workflow)?.to) {
      workflows.closeExitNotice()
    }
  }
)
// The work uses no database (none does yet: a later workflow may keep
// everything in memory).
const noDatabase = computed(() => storeStatus.value.state === 'none')

// On the home page: whether the server works on a store, because someone
// chose a project or a workflow's standard flow, so there is one to name.
const homeStore = computed(
  () =>
    !inWorkflow.value &&
    Boolean(chosen.value && store.value) &&
    !['waiting', 'none'].includes(storeStatus.value.state)
)
// The workflow to go on with from the home page, when it is one that is
// built, and the remembered project that is its own.
const { enter } = useWorkflowEntry()
const resume = computed(() => {
  const found = workflowById(resumeWorkflow.value)
  return found?.available ? found : null
})
const resumeLabel = computed(() =>
  resumeProject.value
    ? [projectName(resumeProject.value), projectVersion(resumeProject.value)]
        .filter(Boolean)
        .join(' · ')
    : ''
)
const resumeTip = computed(() =>
  resumeProject.value
    ? `The project this browser remembers. Continue in ${resume.value?.label} to go on with it, or to choose another.`
    : `This browser remembers no project. Continue in ${resume.value?.label} to go on without one, or to choose one.`
)

const dotClass = computed(() => [
  `is-${storeStatus.value.state}`,
  { 'is-checking': storeStatus.value.checking },
])

watch(
  () => route.path,
  () => projectStore.refreshStoreStatus()
)

// Said in words too, so the state never rests on the dot's colour alone.
// Connecting gets the cycling dots: something is under way.
const connectionLabel = computed(
  () =>
    ({
      reachable: 'Connected',
      unreachable: 'Not connected',
    })[storeStatus.value.state] || 'Connecting'
)
const connectionUnderWay = computed(() => storeStatus.value.state === 'unknown')
const dots = useCyclingDots(connectionUnderWay)

// The store's hover: where it is, whose map named it, and why it cannot be
// reached when it cannot.
const storeTip = computed(() => {
  if (!store.value) return 'Flyover has not heard from the server yet.'
  const lines = [store.value.url]
  if (store.value.source === 'project') lines.push("Named by the open project's map.")
  // The data goes where the store is: said for as long as it is in use.
  if (store.value.external) {
    lines.push("On another server than Flyover's configured store: the data is sent there.")
  }
  if (storeStatus.value.state === 'unreachable' && storeStatus.value.reason) {
    lines.push(storeStatus.value.reason)
  }
  return lines.join('\n')
})

// The map's place against the installation's store, when they differ.
const mismatch = computed(() => storeMismatch(store.value, configuredStore.value))

const projectTip = computed(() => {
  const open = project.value
  if (!open) return `Flyover works without a project: the standard ${workflowName.value} flow.`
  const lines = [[name.value, version.value].filter(Boolean).join(' · ')]
  if (open.description) lines.push(open.description)
  if (open.schemaName) lines.push(`Schema: ${open.schemaName}`)
  if (open.sourceUrl) lines.push(`From: ${open.sourceUrl}`)
  else if (open.fileName) lines.push(`File: ${open.fileName}`)
  return lines.join('\n')
})
</script>

<template>
  <div
    id="project-status-bar"
    class="flyover-statusbar"
  >
    <!-- The page content's container, so the strip lines up with it. -->
    <div class="container container-flyover statusbar-inner">
      <span
        v-if="!inWorkflow && !homeStore"
        id="statusbar-home"
        class="statusbar-item"
      >
        <i
          class="fas fa-home"
          aria-hidden="true"
        />
        Home
        <!-- Nothing to go on with (and the server has answered). -->
        <template v-if="ready && !resume">
          <span aria-hidden="true">·</span>
          <span class="statusbar-muted">Choose a workflow to begin</span>
        </template>
      </span>
      <span
        v-else-if="inWorkflow && waiting"
        id="statusbar-store"
        class="statusbar-item statusbar-waiting"
      >
        <HoverTip
          text="Flyover knows which store to work on once you choose a project, or continue without one."
          placement="below"
          align="start"
          wrap
        >
          <i
            class="fas fa-hourglass-half"
            aria-hidden="true"
          />
          Waiting for a project choice
        </HoverTip>
      </span>
      <span
        v-else-if="inWorkflow && noDatabase"
        id="statusbar-store"
        class="statusbar-item"
      >
        <i
          class="fas fa-database"
          aria-hidden="true"
        />
        No database in use
      </span>
      <!-- The store in use: inside a workflow, and on the home page once
           someone chose what to work on. -->
      <span
        v-else
        id="statusbar-store"
        class="statusbar-item"
      >
        <template v-if="!inWorkflow">
          <span
            id="statusbar-home"
            class="statusbar-item"
          >
            <i
              class="fas fa-home"
              aria-hidden="true"
            />
            Home
          </span>
          <span aria-hidden="true">·</span>
        </template>
        <HoverTip
          :text="datasetsOpen ? '' : storeTip"
          placement="below"
          align="start"
          wrap
        >
          <!-- The datasets, and their deletes, are the workflow's: on the
               home page the store is only named. -->
          <StoreDatasetsMenu v-if="inWorkflow">
            <i
              class="fas fa-database"
              aria-hidden="true"
            />
            {{ storeLabel }}<template v-if="store">
              · <strong>{{ store.repository }}</strong>
            </template>
          </StoreDatasetsMenu>
          <span
            v-else
            id="statusbar-home-store"
          >
            <i
              class="fas fa-database"
              aria-hidden="true"
            />
            {{ storeLabel }} · <strong>{{ store.repository }}</strong>
          </span>
        </HoverTip>
        <HoverTip
          v-if="mismatch"
          v-slot="{ describedby }"
          :text="mismatch.tip"
          placement="below"
          align="start"
          wrap
        >
          <!-- Focusable, so the keyboard reaches its explanation too. -->
          <span
            id="statusbar-mismatch"
            class="statusbar-mismatch"
            role="note"
            tabindex="0"
            :aria-describedby="describedby"
          >
            <i
              class="fas fa-exclamation-triangle"
              aria-hidden="true"
            />
            {{ mismatch.label }}
          </span>
        </HoverTip>
        <span
          aria-hidden="true"
          :class="{ 'statusbar-wrapping-dot': mismatch }"
        >·</span>
        <HoverTip
          v-slot="{ describedby }"
          text="Check the connection again"
          placement="below"
        >
          <button
            id="statusbar-connection"
            type="button"
            class="statusbar-connection"
            :aria-describedby="describedby"
            @click="projectStore.refreshStoreStatus()"
          >
            <span
              class="statusbar-dot"
              :class="dotClass"
              aria-hidden="true"
            />
            <!-- The space sits inside: the template drops those between tags. -->
            <span class="sr-only">{{ 'Connection to the store: ' }}</span>
            <!-- One flex item, so the dots sit right after the word. -->
            <span>{{ connectionLabel }}<span
              v-if="connectionUnderWay"
              class="statusbar-dots"
              aria-hidden="true"
            >{{ '.'.repeat(dots) }}</span></span>
          </button>
        </HoverTip>
      </span>
      <!-- On the home page: what this browser remembers, and the way back. -->
      <span
        v-if="!inWorkflow && resume"
        id="statusbar-resume"
        class="statusbar-item"
      >
        <HoverTip
          :text="resumeTip"
          placement="below"
          align="end"
          wrap
        >
          <i
            class="fas fa-folder-open"
            aria-hidden="true"
          />
          <template v-if="resumeProject">
            Project: <strong>{{ resumeLabel }}</strong>
          </template>
          <template v-else>
            No project
          </template>
        </HoverTip>
        <span aria-hidden="true">·</span>
        <button
          id="statusbar-continue"
          type="button"
          class="statusbar-link"
          @click="enter(resume)"
        >
          Continue in {{ resume.label }}
        </button>
      </span>
      <span
        v-if="inWorkflow"
        id="statusbar-project"
        class="statusbar-item"
      >
        <HoverTip
          :text="projectTip"
          placement="below"
          align="end"
          wrap
        >
          <i
            class="fas fa-folder-open"
            aria-hidden="true"
          />
          <template v-if="project">
            Project: <strong>{{ name }}</strong><template v-if="version">
              · {{ version }}
            </template>
          </template>
          <template v-else>
            No project
          </template>
        </HoverTip>
        <span aria-hidden="true">·</span>
        <button
          id="statusbar-switch"
          type="button"
          class="statusbar-link"
          @click="projectStore.openPicker('switch')"
        >
          {{ project ? 'Switch project' : 'Choose a project' }}
        </button>
        <span aria-hidden="true">·</span>
        <span class="statusbar-exit">
          <button
            id="statusbar-exit"
            type="button"
            class="statusbar-link"
            @click="exitWorkflow"
          >
            <i
              class="fas fa-right-from-bracket"
              aria-hidden="true"
            /> Exit {{ workflowName }}
          </button>
          <SuggestionCoachmark
            v-if="exitNotice"
            align="end"
            :title="`This is the ${workflowName} workflow's home`"
            :body="`To leave the workflow and go back to Flyover's home page, click Exit ${workflowName}.`"
            @close="workflows.closeExitNotice($event)"
          />
        </span>
      </span>
    </div>
  </div>
</template>

<style scoped>
/* A darker shade of the step bar's gradient, so the two read as one header. */
.flyover-statusbar {
  background: linear-gradient(135deg, #4d5fb0 0%, #59387a 100%);
  color: rgba(255, 255, 255, 0.9);
  font-size: 0.8rem;
  line-height: 1.4;
}

.statusbar-inner {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.25rem 1.5rem;
  padding-top: 0.3rem;
  padding-bottom: 0.3rem;
}

.statusbar-item {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.35rem;
}

.statusbar-item strong {
  color: #fff;
}

/* The anchor of the notice beside Exit. */
.statusbar-exit {
  position: relative;
  display: inline-flex;
}

.statusbar-link {
  padding: 0;
  border: 0;
  background: none;
  color: #fff;
  font: inherit;
  text-decoration: underline;
  text-underline-offset: 2px;
  cursor: pointer;
}

.statusbar-link:hover {
  text-decoration-thickness: 2px;
}

.statusbar-link:focus-visible {
  outline: 2px solid rgba(255, 255, 255, 0.85);
  outline-offset: 2px;
  border-radius: 2px;
}

.statusbar-connection {
  display: inline-flex;
  align-items: center;
  gap: 0.3rem;
  padding: 0;
  border: 0;
  background: none;
  color: inherit;
  font: inherit;
  cursor: pointer;
}

.statusbar-connection:focus-visible {
  outline: 2px solid rgba(255, 255, 255, 0.85);
  outline-offset: 2px;
  border-radius: 2px;
}

/* The notice that the map's place and the installation's store differ:
   small, in the warning colour of the app's alerts. */
.statusbar-mismatch {
  display: inline-flex;
  align-items: center;
  gap: 0.3rem;
  padding: 0 0.5rem;
  border-radius: 999px;
  background: #ffc107;
  color: #212529;
  font-size: 0.72rem;
  font-weight: 600;
  line-height: 1.5;
  white-space: nowrap;
  cursor: help;
}

.statusbar-mismatch:focus-visible {
  outline: 2px solid rgba(255, 255, 255, 0.85);
  outline-offset: 2px;
}

/* On a phone the notice takes the rest of the store's line, and the
   connection the next: no dot is left hanging between them. */
@media (max-width: 575.98px) {
  .statusbar-wrapping-dot {
    display: none;
  }
}

/* A thin dark edge sets the dot off the purple without the whitish halo a
   light ring gave it. */
.statusbar-dot {
  display: inline-block;
  width: 0.55rem;
  height: 0.55rem;
  border-radius: 50%;
  background: #adb5bd;
  box-shadow: 0 0 0 1px rgba(0, 0, 0, 0.3);
}

.statusbar-dot.is-reachable {
  background: #28a745;
}

.statusbar-dot.is-unreachable {
  background: #dc3545;
}

.statusbar-dot.is-checking,
.statusbar-dot.is-unknown {
  animation: statusbar-pulse 1s ease-in-out infinite alternate;
}

/* Room for three dots, so the label does not shift as they count. */
.statusbar-dots {
  display: inline-block;
  width: 1.1em;
  text-align: left;
}

.statusbar-waiting,
.statusbar-muted {
  font-style: italic;
}

@keyframes statusbar-pulse {
  from {
    opacity: 0.4;
  }
  to {
    opacity: 1;
  }
}

@media (prefers-reduced-motion: reduce) {
  .statusbar-dot.is-checking,
  .statusbar-dot.is-unknown {
    animation: none;
  }
}
</style>
