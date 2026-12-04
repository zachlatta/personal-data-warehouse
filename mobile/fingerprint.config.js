// The runtime version is the native fingerprint (app.json `runtimeVersion.policy`), and an
// OTA update reaches only an installed build with the same runtime. Some config plugins
// change how the APK is built, never the native code the JS runs against, so they are kept
// out of the hash: otherwise a build-tuning commit strands every installed phone on its
// last update until a new build is installed. That happened on 2026-11-28, when adding
// `with-bounded-gradle` (Gradle heaps, workers, CMake job pools, default ABI) moved the
// Android runtime and no later OTA reached the phone. The plugins stay active for real
// builds; only the fingerprint ignores them. Add a plugin here only if it cannot change
// what native code ships.

/** @type {readonly string[]} */
const BUILD_ONLY_PLUGINS = Object.freeze(['./plugins/with-bounded-gradle']);

function pluginName(entry) {
  return Array.isArray(entry) ? entry[0] : entry;
}

// The `expoConfig` source is the resolved app config as sorted JSON. Dropping the
// build-only entries and serializing again gives exactly the contents fingerprint
// hashes for an app.json that never listed them.
function withoutBuildOnlyPlugins(contents) {
  const config = JSON.parse(contents);
  if (!Array.isArray(config.plugins)) {
    return contents;
  }
  config.plugins = config.plugins.filter((entry) => !BUILD_ONLY_PLUGINS.includes(pluginName(entry)));
  return JSON.stringify(config);
}

/** @type {import('@expo/fingerprint').Config} */
module.exports = {
  ignorePaths: BUILD_ONLY_PLUGINS.map((plugin) => `${plugin.replace(/^\.\//, '')}.js`),
  fileHookTransform(source, chunk) {
    if (source.type === 'contents' && source.id === 'expoConfig' && typeof chunk === 'string') {
      return withoutBuildOnlyPlugins(chunk);
    }
    return chunk;
  },
};
module.exports.BUILD_ONLY_PLUGINS = BUILD_ONLY_PLUGINS;
module.exports.withoutBuildOnlyPlugins = withoutBuildOnlyPlugins;
