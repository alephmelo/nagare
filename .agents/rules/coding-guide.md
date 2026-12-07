---
trigger: always_on
---

# Coding Rules & Guidelines

- **Behavioral tests** cover normal workflows and integrations. Use focused unit tests for important edge cases that are difficult to reach through a workflow.
- **Simplicity First**: Write readable, straightforward Go code. Avoid over-engineering, complex abstractions, or unnecessary design patterns.
- **Meaningful Comments Only**: Do not write random or redundant comments (e.g., `// parse string` above `parseString()`). Code should be self-documenting. Only comment non-obvious "why" decisions. No monologues.
- **Maximize Reuse**: Reuse standard library functionality and well-established, lightweight community packages (like `robfig/cron/v3`) instead of rolling custom solutions, unless building it from scratch is significantly leaner. Look for opportunities to extract reusable helper functions in the project.
- **Idiomatic Go**: Use native Go concepts effectively—interfaces for abstractions, goroutines/channels for concurrency—and adhere to standard Go formatting and error handling.
- **Frontend stack** uses Next.js App Router with Mantine 8.
- **Frontend Styling**: Adhere strictly to Mantine components and hooks instead of custom CSS/Tailwind utilities where possible to ensure a cohesive, accessible component system. Ensure the UI feels premium with dynamic, vibrant design, Micro-animations, and a responsive layout.
- **Frontend TDD**: Keep components lean and focused. Write simple tests for data fetching or complex state logic if necessary, but prioritize rapid UI iteration over sprawling test suites for standard components.
