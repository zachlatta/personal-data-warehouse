package tool

// ReminderMetaKey is where a tool result's _meta carries one line for the
// agent that made the call, beside what the tool returned and never in it.
// `pdw call` leaves it in a JSON envelope and prints it to stderr otherwise.
const ReminderMetaKey = "pdw/reminder"
