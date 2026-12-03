<script setup>
import { nextTick, ref, useId } from 'vue'

// A tooltip in the style of the home page's step tiles (.bootstrap-tooltip
// in assets/main.css), for what it wraps. It shows while the pointer is
// over it or the keyboard focus is inside it, and Escape hides it. The slot
// receives `describedby`, the tooltip's id while it shows, for a focusable
// element inside to point aria-describedby at.
//
// A tooltip that would run off the side of the screen (a wide one beside an
// anchor in the middle of a phone's screen) moves back onto it; its arrow
// stays under the anchor.

const props = defineProps({
  text: { type: String, default: '' },
  // above | below
  placement: { type: String, default: 'above' },
  // start | center | end: which edge of the anchor it lines up with
  align: { type: String, default: 'center' },
  // Let longer text wrap (and keep its line breaks).
  wrap: { type: Boolean, default: false },
})

const id = useId()
const shown = ref(false)
const tip = ref(null)
// How far the tooltip moves sideways to stay on the screen, in pixels.
const nudge = ref(0)
// The room kept between the tooltip and the screen's edge.
const EDGE = 8

async function show() {
  if (!props.text || shown.value) return
  nudge.value = 0
  shown.value = true
  await nextTick()
  keepOnScreen()
}

// Measured once it shows: as far back as it sticks out, and never past the
// other edge.
function keepOnScreen() {
  const box = tip.value?.getBoundingClientRect()
  const width = document.documentElement.clientWidth
  if (!box?.width || !width) return
  const pastRight = box.right - (width - EDGE)
  const pastLeft = EDGE - box.left
  if (pastRight > 0) nudge.value = -Math.min(pastRight, Math.max(-pastLeft, 0))
  else if (pastLeft > 0) nudge.value = Math.min(pastLeft, Math.max(-pastRight, 0))
}

function hide() {
  shown.value = false
}
</script>

<template>
  <span
    class="hover-tip"
    @mouseenter="show"
    @mouseleave="hide"
    @focusin="show"
    @focusout="hide"
    @keydown.esc="hide"
  >
    <slot :describedby="shown && text ? id : undefined" />
    <span
      v-if="shown && text"
      :id="id"
      ref="tip"
      role="tooltip"
      :style="nudge ? { '--hover-tip-nudge': `${nudge}px` } : undefined"
      class="bootstrap-tooltip"
      :class="[
        placement === 'below' ? 'is-below' : '',
        align !== 'center' ? `is-${align}` : '',
        { 'is-wrapping': wrap },
      ]"
    >{{ text }}</span>
  </span>
</template>

<style scoped>
.hover-tip {
  position: relative;
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: inherit;
}

/* Moved back onto the screen (see keepOnScreen), on top of however its
   alignment places it; the arrow moves the other way, so it stays put. */
.bootstrap-tooltip {
  translate: var(--hover-tip-nudge, 0px) 0;
}

.bootstrap-tooltip::after {
  translate: calc(-1 * var(--hover-tip-nudge, 0px)) 0;
}
</style>
