<script setup>
import { computed } from 'vue'
import { storeHost } from '@/lib/project'

// Said before Flyover opens a project whose map names a store on another
// server than its configured one. With the project open every step works on
// that store, so the data goes there. The server only opens stores on
// servers the installation allows (FLYOVER_ALLOWED_STORE_HOSTS); whether
// this map is one to trust is the user's to say.

const props = defineProps({
  // The store as the server's check describes it: { url, repository, ... }.
  store: { type: Object, required: true },
  // What the workflow calls its store ("RDF store").
  storeLabel: { type: String, default: 'store' },
})

const host = computed(() => storeHost(props.store))
</script>

<template>
  <div
    class="alert alert-danger external-store-warning"
    role="alert"
  >
    <strong>
      <i
        class="fas fa-exclamation-triangle"
        aria-hidden="true"
      /> This {{ storeLabel }} is on another server: {{ host }}
    </strong>
    <p class="external-store-warning-text">
      With this project open, every step works on that server. The data you ingest, and
      what you describe and annotate, are sent to <strong>{{ host }}</strong>, not to
      Flyover's configured {{ storeLabel }}. Go on only if you trust that server and where
      this map came from.
    </p>
  </div>
</template>

<style scoped>
.external-store-warning-text {
  margin: 0.35rem 0 0;
}
</style>
