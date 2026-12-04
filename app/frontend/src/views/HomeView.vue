<script setup>
// Flyover's home page: the workflows, each a tile. Choosing RDF asks for the
// project's JSON-LD here first, and then goes on to the workflow's own
// landing page (RdfLandingView); see useWorkflowEntry. OMOP and CSV are
// under development, and say so.
//
// A user who comes back here left work in a workflow. Its tile says so in a
// mark that shows above it, as a card behind the tile, with the project
// this browser remembers for it; the status bar says what is still loaded
// (see ProjectStatusBar).
import { computed } from 'vue'
import { storeToRefs } from 'pinia'
import { useWorkflowEntry } from '@/composables/useWorkflowEntry'
import { projectName, projectVersion } from '@/lib/project'
import { WORKFLOWS, workflowById } from '@/lib/workflows'
import { useProjectStore } from '@/stores/project'

const { enter } = useWorkflowEntry()
const rdf = workflowById('rdf')

const { resumeWorkflow, resumeProject } = storeToRefs(useProjectStore())
// The workflow last used, when it is one that is built.
const lastUsed = computed(() => {
  const found = workflowById(resumeWorkflow.value)
  return found?.available ? found.id : null
})
const lastUsedProject = computed(() =>
  resumeProject.value
    ? [projectName(resumeProject.value), projectVersion(resumeProject.value)]
        .filter(Boolean)
        .join(' · ')
    : ''
)
</script>

<template>
  <div>
    <div class="hero-section">
      <h1 class="hero-title">
        Welcome to Flyover
      </h1>
      <p class="hero-subtitle mb-0">
        A privacy-aware tool to transform your data into F.A.I.R. semantically interoperable
        resources
      </p>
    </div>

    <div class="row justify-content-center">
      <div
        v-for="workflow in WORKFLOWS"
        :key="workflow.id"
        class="col-xl-4 col-lg-4 col-md-6 mb-4 workflow-column"
      >
        <div
          :id="`${workflow.id}-card`"
          class="workflow-card"
          :class="{ 'is-last-used': workflow.id === lastUsed }"
          role="button"
          tabindex="0"
          @click="enter(workflow)"
          @keyup.enter="enter(workflow)"
        >
          <!-- Behind the tile of the workflow last used, showing above it,
               and part of it: it moves with the tile and opens the workflow
               as the tile does. It takes no room, so the tiles stay where
               they are. -->
          <p
            v-if="workflow.id === lastUsed"
            :id="`${workflow.id}-last-used`"
            class="workflow-last-used"
          >
            <i
              class="fas fa-clock-rotate-left"
              aria-hidden="true"
            />
            Last used<template v-if="lastUsedProject">
              · {{ lastUsedProject }}
            </template>
          </p>
          <span
            v-if="!workflow.available"
            class="badge workflow-badge"
          >Under development</span>
          <!-- The workflow's logo in white, as the steps' icons on the RDF
               landing. -->
          <div
            class="step-icon"
            :class="workflow.iconClass"
          >
            <img
              v-if="workflow.logo"
              class="workflow-logo"
              :class="{ 'is-whitened': workflow.logo.whiten }"
              :src="workflow.logo.src"
              :alt="workflow.logo.alt"
            >
            <i
              v-else
              class="fas"
              :class="workflow.icon"
              aria-hidden="true"
            />
          </div>
          <h3 class="step-title">
            {{ workflow.label }}
          </h3>
          <!-- The text grows, so the lists below line up across the tiles. -->
          <div class="workflow-text">
            <p class="step-description">
              {{ workflow.description }}
            </p>
            <p
              v-if="workflow.note"
              class="workflow-note"
            >
              <!-- Each line on a line of its own. A link opens beside Flyover,
                   and does not open the tile. The parts carry their own
                   spaces (v-text keeps the template's line breaks out of the
                   sentence). -->
              <span
                v-for="(line, l) in workflow.note"
                :key="l"
                class="workflow-note-line"
              >
                <template
                  v-for="(part, i) in line"
                  :key="i"
                >
                  <a
                    v-if="part.href"
                    :href="part.href"
                    target="_blank"
                    rel="noopener noreferrer"
                    @click.stop
                    @keyup.enter.stop
                    v-text="part.text"
                  />
                  <span
                    v-else
                    v-text="part"
                  />
                </template>
              </span>
            </p>
          </div>
          <ul class="step-features">
            <li
              v-for="feature in workflow.features"
              :key="feature"
            >
              <i class="fas fa-check" /> {{ feature }}
            </li>
          </ul>
        </div>
      </div>
    </div>

    <div class="cta-section">
      <h3><i class="fas fa-rocket text-primary" /> Ready to Get Started?</h3>
      <p class="mb-4">
        Use a shared JSON-LD to align your data with partners, or familiarise yourself with the
        workflow without one.
      </p>
      <button
        id="home-start"
        type="button"
        class="btn btn-primary btn-lg"
        @click="enter(rdf)"
      >
        <i class="fas fa-play" /> Start Data F.A.I.R.-ification Process
      </button>
    </div>
  </div>
</template>

<style scoped>
.hero-section::before {
  background-image: url('/static/image-flyover.svg');
}

/* The rounding of a tile's corners, which the mark behind it takes up. */
.workflow-card {
  --tile-rounding: 15px;

  position: relative;
  border-radius: var(--tile-rounding);
  cursor: pointer;
}

/* The mark of the workflow last used: a card behind its tile, in a dotted
   line, as wide as the tile and with its rounding. It shows above the tile
   and reaches down behind the tile's rounded corners, so its sides run
   into the tile's. It is the tile's own, so it lifts with the tile on
   hover. */
.workflow-last-used {
  position: absolute;
  right: 0;
  bottom: calc(100% - var(--tile-rounding));
  left: 0;
  z-index: -2;
  margin: 0;
  padding: 0.3rem 1rem calc(var(--tile-rounding) + 0.3rem);
  overflow: hidden;
  border: 2px dotted rgba(118, 75, 162, 0.55);
  border-bottom: 0;
  border-radius: var(--tile-rounding) var(--tile-rounding) 0 0;
  background: #f4f1f8;
  color: #495057;
  font-size: 0.75rem;
  line-height: 1.2;
  text-align: center;
  text-overflow: ellipsis;
  white-space: nowrap;
}

/* The tile lies over its mark, and its shade falls on it. A tile's own
   background and shade lie under everything in the tile, the mark too, so
   the tile draws its top once more over the mark (::before), background
   and shade as they are at that moment. Only the strip the mark lies
   behind (the clip, which ends a little under the mark so that no seam
   shows between them): anywhere else the shade would be laid twice. The
   mark is not see-through, so there the shade under it does not show. */
.workflow-card.is-last-used {
  isolation: isolate;
}

.workflow-card.is-last-used::before {
  position: absolute;
  inset: 0;
  z-index: -1;
  border-radius: inherit;
  background: inherit;
  box-shadow: inherit;
  clip-path: inset(-3rem 0 calc(100% - 2 * var(--tile-rounding)) 0);
  content: '';
}

.workflow-last-used i {
  margin-right: 0.15rem;
}

/* The old stylesheet gives every icon a right margin, which pushes it off
   the centre of its circle. */
.step-icon > i {
  margin: 0;
}

/* As large as the steps' icons look in their circles. */
.workflow-logo {
  width: 40px;
  height: 40px;
  object-fit: contain;
}

/* A drawing in black (RDF's knowledge graph), turned white. */
.workflow-logo.is-whitened {
  filter: brightness(0) invert(1);
}

.workflow-text {
  flex-grow: 1;
  width: 100%;
}

/* Small print, close under the description it qualifies. */
.workflow-note-line {
  display: block;
}

.workflow-note {
  margin: -0.75rem 0 1.25rem;
  color: #6c757d;
  font-size: 0.75rem;
  text-align: center;
}

.workflow-badge {
  position: absolute;
  top: 0.75rem;
  right: 0.75rem;
  background: rgba(118, 75, 162, 0.12);
  color: #764ba2;
  font-weight: 500;
}
</style>
