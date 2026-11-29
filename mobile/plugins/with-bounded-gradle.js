// Bounds Gradle, Kotlin, and native CMake/ninja memory and parallelism in the
// generated android/ project. Baseline `assembleDebug` peaks at ~15.6 GiB
// across Gradle/Kotlin JVMs + native C++ compilation across 4 ABIs on 24 vCPUs
// and leaves ~7.3 GiB of lingering Gradle/Kotlin daemons resident after exit.
// Defaults `reactNativeArchitectures` to `arm64-v8a` (override with
// `PDW_ANDROID_ARCHS` at prebuild time) and caps ninja compile/link job pools.

const DEFAULT_ANDROID_ARCHS = 'arm64-v8a';

const BOUNDED_GRADLE_PROPERTIES = Object.freeze({
  'org.gradle.jvmargs': '-Xmx2048m -XX:MaxMetaspaceSize=512m',
  'kotlin.daemon.jvmargs': '-Xmx1024m',
  'kotlin.compiler.execution.strategy': 'in-process',
  'org.gradle.daemon': 'false',
  'org.gradle.parallel': 'false',
  'org.gradle.workers.max': '2',
});

const CMAKE_JOB_POOL_MARKER = '// pdw-bounded-cmake-jobs';
const CMAKE_JOB_POOL_SNIPPET = `
${CMAKE_JOB_POOL_MARKER}
subprojects { subproject ->
  subproject.afterEvaluate {
    def androidExt = subproject.extensions.findByName("android")
    if (androidExt != null && androidExt.hasProperty("defaultConfig")) {
      androidExt.defaultConfig.externalNativeBuild.cmake.arguments(
        "-DCMAKE_JOB_POOLS=compile=4;link=2",
        "-DCMAKE_JOB_POOL_COMPILE=compile",
        "-DCMAKE_JOB_POOL_LINK=link"
      )
    }
  }
}
`;

// Pure, so plugin tests can verify idempotency and property replacement
// without running a full Expo prebuild.
function applyGradleProperties(properties, env = process.env) {
  const archs = (env?.PDW_ANDROID_ARCHS ?? '').trim() || DEFAULT_ANDROID_ARCHS;
  const desired = {
    ...BOUNDED_GRADLE_PROPERTIES,
    reactNativeArchitectures: archs,
  };
  const keys = Object.keys(desired);
  const filtered = properties.filter((item) => !(item.type === 'property' && keys.includes(item.key)));
  for (const key of keys) {
    filtered.push({
      type: 'property',
      key,
      value: desired[key],
    });
  }
  return filtered;
}

function applyProjectBuildGradle(contents) {
  if (contents.includes(CMAKE_JOB_POOL_MARKER)) {
    return contents;
  }
  const anchor = 'apply plugin: "expo-root-project"';
  if (contents.includes(anchor)) {
    return contents.replace(anchor, `${CMAKE_JOB_POOL_SNIPPET.trimStart()}\n${anchor}`);
  }
  return `${contents.trimEnd()}\n${CMAKE_JOB_POOL_SNIPPET}`;
}

function withBoundedGradle(config) {
  const { withGradleProperties, withProjectBuildGradle } = require('expo/config-plugins');
  config = withGradleProperties(config, (config) => {
    config.modResults = applyGradleProperties(config.modResults);
    return config;
  });
  return withProjectBuildGradle(config, (config) => {
    config.modResults.contents = applyProjectBuildGradle(config.modResults.contents);
    return config;
  });
}

module.exports = withBoundedGradle;
module.exports.DEFAULT_ANDROID_ARCHS = DEFAULT_ANDROID_ARCHS;
module.exports.BOUNDED_GRADLE_PROPERTIES = BOUNDED_GRADLE_PROPERTIES;
module.exports.CMAKE_JOB_POOL_MARKER = CMAKE_JOB_POOL_MARKER;
module.exports.applyGradleProperties = applyGradleProperties;
module.exports.applyProjectBuildGradle = applyProjectBuildGradle;
