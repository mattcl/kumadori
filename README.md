# kumadori

`kumadori` is a simple library to aid in implementing actor-like processes using
`tokio` channels and tasks. This is structured around the way I commonly
implement these actors, with the intention of reducing the amount of
boilerplate in my own projects, particularly around cancellation, cleanup, and
channel management.

This is opinionated and very basic, meaning it probably will not meet everyone's
needs, and creating a general purpose actor implementation was not the goal
here. My recommendation would be to use one of the many other actor
frameworks/crates out there.
