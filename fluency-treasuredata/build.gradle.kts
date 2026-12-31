dependencies {
  implementation(projects.fluencyCore)

  implementation("com.treasuredata.client:td-client:1.2.0")
  implementation("com.google.guava:guava:33.8.0-jre")
  testImplementation("com.fasterxml.jackson.datatype:jackson-datatype-json-org:2.22.4")
  testImplementation("com.fasterxml.jackson.datatype:jackson-datatype-jdk8:2.23.1")
  implementation("com.squareup.okhttp3:okhttp:4.12.1")
}
