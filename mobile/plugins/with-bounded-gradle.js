// Bounds Gradle and Kotlin daemon memory and worker parallelism in the
// generated android/gradle.properties so local and workflow Android builds do
// not spawn unbounded JVMs (~12-15 GiB peak) or leave persistent daemons
// resident after a build finishes.

const BOUNDED_GRADLE_PROPERTIES = Object.freeze({
  'org.gradle.jvmargs': '-Xmx2048m -XX:MaxMetaspaceSize=512m',
  'kotlin.daemon.jvmargs': '-Xmx1024m',
  'kotlin.compiler.execution.strategy': 'in-process',
  'org.gradle.daemon': 'false',
  'org.gradle.parallel': 'false',
  'org.gradle.workers.max': '2',
});

// Pure, so plugin tests can verify idempotency and property replacement
// without running a full Expo prebuild.
function applyGradleProperties(properties) {
  const keys = Object.keys(BOUNDED_GRADLE_PROPERTIES);
  const filtered = properties.filter((item) => !(item.type === 'property' && keys.includes(item.key)));
  for (const key of keys) {
    filtered.push({
      type: 'property',
      key,
      value: BOUNDED_GRADLE_PROPERTIES[key],
    });
  }
  return filtered;
}

function withBoundedGradle(config) {
  const { withGradleProperties } = require('expo/config-plugins');
  return withGradleProperties(config, (config) => {
    config.modResults = applyGradleProperties(config.modResults);
    return config;
  });
}

module.exports = withBoundedGradle;
module.exports.BOUNDED_GRADLE_PROPERTIES = BOUNDED_GRADLE_PROPERTIES;
module.exports.applyGradleProperties = applyGradleProperties;
