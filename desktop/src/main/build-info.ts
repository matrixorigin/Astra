declare const __ASTRA_BUILD_COMMIT__: string
declare const __ASTRA_BUILD_TIME__: string
declare const __ASTRA_UPDATE_FEED_URL__: string

export const buildInfo = {
  commit: __ASTRA_BUILD_COMMIT__,
  time: __ASTRA_BUILD_TIME__,
  updateFeedUrl: __ASTRA_UPDATE_FEED_URL__,
}
