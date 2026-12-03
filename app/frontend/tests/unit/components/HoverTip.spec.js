import { describe, it, expect, afterEach, beforeEach, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import HoverTip from '@/components/HoverTip.vue'

// The app's tooltip, in the style of the home page's step tiles.

function mountTip(props = {}, slot = '<span class="anchor">Anchor</span>') {
  return mount(HoverTip, { props: { text: 'Explains the anchor', ...props }, slots: { default: slot } })
}

describe('HoverTip', () => {
  it('shows on hover, above the anchor, centred, in the tiles\' style', async () => {
    const wrapper = mountTip()
    expect(wrapper.find('[role="tooltip"]').exists()).toBe(false)

    await wrapper.trigger('mouseenter')

    const tip = wrapper.find('[role="tooltip"]')
    expect(tip.text()).toBe('Explains the anchor')
    expect(tip.classes()).toEqual(['bootstrap-tooltip'])
    await wrapper.trigger('mouseleave')
    expect(wrapper.find('[role="tooltip"]').exists()).toBe(false)
  })

  it('can sit below its anchor, lined up with either edge, and wrap', async () => {
    const wrapper = mountTip({ placement: 'below', align: 'end', wrap: true })

    await wrapper.trigger('mouseenter')

    expect(wrapper.find('[role="tooltip"]').classes()).toEqual([
      'bootstrap-tooltip',
      'is-below',
      'is-end',
      'is-wrapping',
    ])
  })

  it('shows while the keyboard focus is inside, and Escape hides it', async () => {
    const wrapper = mount(HoverTip, {
      props: { text: 'Check again' },
      slots: {
        default: `<template #default="{ describedby }">
          <button :aria-describedby="describedby">Go</button>
        </template>`,
      },
    })
    const button = wrapper.find('button')

    await button.trigger('focusin')
    const tip = wrapper.find('[role="tooltip"]')
    expect(button.attributes('aria-describedby')).toBe(tip.attributes('id'))

    await button.trigger('keydown', { key: 'Escape' })
    expect(wrapper.find('[role="tooltip"]').exists()).toBe(false)
    expect(button.attributes('aria-describedby')).toBeUndefined()
  })

  describe('beside the edge of the screen', () => {
    // A screen 390 pixels wide, and a tooltip measured where its
    // alignment put it. Until a test says so, nothing can be measured, as
    // in a test without a layout.
    let screen = 0
    let measured = null

    function onAScreen(box, width = 390) {
      screen = width
      measured = { width: box.right - box.left, ...box }
    }

    beforeEach(() => {
      screen = 0
      measured = null
      Object.defineProperty(document.documentElement, 'clientWidth', {
        configurable: true,
        get: () => screen,
      })
      vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(
        () => measured ?? { left: 0, right: 0, width: 0 }
      )
    })

    async function nudgeOf(wrapper) {
      await wrapper.trigger('mouseenter')
      await flushPromises()
      return wrapper.find('[role="tooltip"]').element.style.getPropertyValue('--hover-tip-nudge')
    }

    afterEach(() => {
      delete document.documentElement.clientWidth
      vi.restoreAllMocks()
    })

    it('stays where its alignment puts it while it fits', async () => {
      onAScreen({ left: 16, right: 374 })

      expect(await nudgeOf(mountTip({ wrap: true }))).toBe('')
    })

    it('moves back by as much as it sticks out on the right', async () => {
      // 552 is 170 past the 382 that leaves room at the edge.
      onAScreen({ left: 194, right: 552 })

      expect(await nudgeOf(mountTip({ wrap: true, align: 'start' }))).toBe('-170px')
    })

    it('moves back by as much as it sticks out on the left', async () => {
      onAScreen({ left: -40, right: 200 })

      expect(await nudgeOf(mountTip({ wrap: true, align: 'end' }))).toBe('48px')
    })

    it('never moves past the other edge', async () => {
      // Wider than the screen has room for: it keeps to the left edge.
      onAScreen({ left: 100, right: 500 }, 390)
      expect(await nudgeOf(mountTip())).toBe('-92px')

      onAScreen({ left: -100, right: 380 }, 390)
      expect(await nudgeOf(mountTip())).toBe('2px')
    })

    it('measures again each time it shows', async () => {
      onAScreen({ left: 194, right: 552 })
      const wrapper = mountTip()
      expect(await nudgeOf(wrapper)).toBe('-170px')
      await wrapper.trigger('mouseleave')

      onAScreen({ left: 16, right: 374 })
      expect(await nudgeOf(wrapper)).toBe('')
    })

    it('leaves a tooltip alone where nothing can be measured', async () => {
      expect(await nudgeOf(mountTip())).toBe('')
    })
  })

  it('shows nothing without text', async () => {
    const wrapper = mountTip({ text: '' })

    await wrapper.trigger('mouseenter')

    expect(wrapper.find('[role="tooltip"]').exists()).toBe(false)
  })
})
