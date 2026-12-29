# Unknown values

A supervisor must keep doing known work when the control plane sends an enum, failure reason, pause reason or field it does not recognise. Decode received messages with the generated protocol types. Keep request validation strict.

An unknown value logs one plain line: `the control plane sent something this supervisor doesn't recognise; update the supervisor`. Never panic or expose a decode error for it. Ignore work that needs an unknown variant. Preserve free-form failure and pause reasons and their known pacing effects.

Test every received message family through the real receiver. Put unknown variants and extra fields in visible test inputs. Assert the update line and continued known work.
