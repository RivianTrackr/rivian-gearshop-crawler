## Design

For RivianTrackr work (riviantrackr.com, its plugins, posts, emails, admin screens and standalone tools), the RivianTrackr design system is the one reference: https://claude.ai/artifact/BahRkLrHxyUuXTwv1CtoTZ. The versioned copy is `~/Developer/riviantrackr-server/design-system/`: `README.md` holds the rules, `tokens.json` the tokens (light and dark), `components/<Name>/README.md` the spec for each of 28 components. Read the rules and the specs you need before building or restyling anything.

Rules that always apply:

- Light ("paper and ink") is the default and dark ("ink & brass") the option. Every consumer screen works in both, built on tokens, contrast checked in both. The mode is `data-rt-theme="light|dark"` on `<html>`.
- Site tokens are `--rtc-*`. Plugins keep their own prefix but point it at the site token with a dark fallback, for example `--rtr-card: var(--rtc-card, #16191e)`.
- Gold `#fba919` is a fill only, with `#15130e` text on it. Gold as text is brass `#8a5800` in light (`rtc-accent-text`). One gold button per view.
- Sentence case everywhere on site pages, no uppercase tracked labels, no decorative heading icons. 12px is the smallest text. Dates in mono 12px muted. Tap areas at least 40px.
- Segmented controls: gold when they filter a list, neutral raised when they pick a vehicle, section or setting.
- Empty states: a heading, one sentence and a next-step button, no big icon. Toasts bottom center. Dialogs 520px with 16px corners, a bottom sheet at 640px and below.
- Admin screens use the same paper palette with gold actions, not the old blue `#0071e3` palette.
- Article tables copy `~/Developer/R2 Content/table-template.html` (the card from post 20129).
- When work adds a component or changes a token or rule, update the design system folder in the same change and republish the page (`design-system/HOW-TO-UPDATE.md`).
