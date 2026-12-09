# JSON Structure inference heuristics

This document explains how `json2s` turns observed JSON values into a JSON
Structure schema, including the rules for enums and object variants. It describes
the current implementation, not a normative part of the JSON Structure standard.

Inference proposes a model from samples. It cannot establish the complete domain
of a field, prove that a category set is closed, or distinguish every accidental
correlation from a real discriminator.

Implementation:

- [JSON input loading and conversion](../avrotize/jsontoschema.py)
- [JSON Structure type aggregation and schema generation](../avrotize/schema_inference.py)
- [Shared choice detector](../avrotize/choice_inference.py)
- [Identifier and wire-name helpers](../avrotize/common.py)

The choice detector is also used by Avro inference. The JSON Structure type
mapping, union representation, enum discovery, and inheritance rules below are
specific to `json2s`; they should not be assumed to describe Avro output.

## Contents

- [Controls and input samples](#controls-and-input-samples)
- [Score defaults at a glance](#score-defaults-at-a-glance)
- [Aggregating observed types](#aggregating-observed-types)
- [Temporal strings and enum discovery](#temporal-strings-and-enum-discovery)
- [Detecting object variants](#detecting-object-variants)
- [Nested discriminators and choice depth](#nested-discriminators-and-choice-depth)
- [Justification of scores and cutoffs](#justification-of-scores-and-cutoffs)
- [Representing variants](#representing-variants)
- [Names and JSON wire compatibility](#names-and-json-wire-compatibility)
- [Worked example: mixed primitive values](#worked-example-mixed-primitive-values)
- [Representative regression cases](#representative-regression-cases)
- [Limitations](#limitations)
- [Changing the heuristics](#changing-the-heuristics)

## Controls and input samples

| Control | Default | Effect |
| --- | --- | --- |
| `--sample-size` | `0` | Maximum number of loaded root values; `0` loads all. |
| `--infer-choices` | Off | Enables detection of object variants. Ordinary mixed-type unions do not require this flag. |
| `--choice-depth` | `1` | Maximum number of inferred object-variant levels along a branch. Ordinary object and array nesting does not consume a level. |
| `--infer-enums` | Off | Enables automatic enum discovery from repeated strings. Discriminator singleton constraints are independent of this flag. |

Files are processed in the supplied order. The loader first tries each complete
file as one JSON value. A top-level JSON array remains one array value; its items
are not counted separately against `--sample-size`. If complete-document parsing
fails, the loader tries JSONL and counts each successfully parsed line as a root
value. Blank and malformed JSONL lines are skipped. Conversion fails if no valid
root values were loaded.

Sampling takes the first retained values, not a random or stratified sample. All
subsequent rules refer to those retained values. Array-element inference examines
all elements of the retained arrays.

The processing sequence is:

1. Group values at a location by JSON type.
2. Aggregate every value in each group.
3. For objects, optionally detect variants before aggregating their properties.
4. Recursively infer properties and array elements.
5. Combine incompatible types without changing the JSON layout.
6. Add definitions and document metadata.

## Score defaults at a glance

These are the current default thresholds and assigned scores. Most are fixed
implementation constants, not CLI options. Comparisons are shown exactly:
`> 0.9` excludes the boundary, whereas `>= 0.9` includes it. Scores are ranking
signals, not confidence probabilities. See
[Justification of scores and cutoffs](#justification-of-scores-and-cutoffs)
for their rationale and limitations.

### Assigned and computed scores

| Score | Default value or calculation |
| --- | --- |
| Signature similarity | Jaccard intersection/union; two empty signatures score `1.0`. |
| Direct structural acceptance | Correlation score `1.0`; structural cohesion is the unweighted mean of group required/possible field ratios. |
| Multi-cluster correlation | Fraction of distinct labels confined to exactly one initial cluster. |
| Single-cluster correlation | `max(1 - mean pairwise maximum similarity, signature distinctness)`. |
| Envelope-name evidence | Raises the single-cluster score to at least `0.95`. |
| Nested-shape acceptance | Sets the single-cluster score to `1.0`. |
| Structural cohesion on other paths | `0.0` (not computed on those paths). |

### Score thresholds and coverage gates

| Rule | Default comparison | Configuration |
| --- | --- | --- |
| Initial cluster membership | Similarity `>= 0.5` | `infer_choice_type(..., similarity_threshold=0.5)`; nested lookahead separately uses fixed `0.5`. |
| Refinement move | Similarity improvement `> 0.1` | Fixed. |
| Likely-ID rejection | Uniqueness `> 0.8` **and** distinct values / clusters `> 3` | Fixed; both conditions must hold. |
| Direct structural group cohesion | Every group `>= 0.5` | Fixed. |
| Nested payload-path cohesion | Every group `>= 0.5` | Fixed; evaluated on paths of length `2`. |
| Multi-cluster acceptance | Correlation `>= 0.9` | Internal `_detect_discriminators(..., min_correlation=0.9)` default; not exposed by `json2s`. |
| Single-cluster separation route | Mean pairwise maximum similarity `< 0.7` | Fixed; alternative to consistency/distinctness or envelope/nested evidence. |
| Single-cluster consistency/distinctness route | Consistency `> 0.9` **and** distinctness `> 0.9` | Fixed; both conditions must hold on this route. |
| Envelope-name evidence | Matching groups / groups `>= 0.5` | Fixed; matches must be exclusive required field names. |
| Sparse binary veto: exclusive-field size | Mean nonempty exclusive-field count `<= 1.5` | Fixed; only one part of the conjunctive veto. |
| Sparse binary veto: overlap | Mean pairwise maximum similarity `> 0.6` | Fixed; only one part of the conjunctive veto. |
| Single-cluster/fallback wrapper | Selected score `> 0.3` | Fixed; currently redundant with preceding acceptance rules. |
| Nested multi-cluster wrapper | Selected score `>= 0.8` | Fixed; currently redundant with preceding acceptance rules. |
| Nested single-cluster wrapper | Selected score `> 0.3` | Fixed; currently redundant with preceding acceptance rules. |
| Nested-object coverage for lookahead | Nonempty objects / parent samples `>= 0.8` | Fixed; distinct from the nested score gate above. |
| Automatic enum repetition | Distinct strings / string observations `<= 0.1` | Inferrer constructor `enum_max_ratio=0.1`; not a CLI option. |

### Related support and search defaults

| Rule | Default |
| --- | --- |
| Discriminator eligibility | Scalar presence in `100%` of current object samples; at least `2` distinct typed values. |
| Direct/nested structural evidence support | At least `2` samples per label and a distinguishing required shape for every pair. |
| Multi-cluster count guard | At least as many labels as initial clusters. |
| Sparse veto scope/support | Exactly `2` groups; smaller group has `< 5` samples; no envelope evidence or strict-subset exemption. The other veto conditions above must also hold. |
| Clustering refinement budget | At most `3` passes. |
| Nested shape walk | Depth `3`. |
| Nested discriminator lookahead | Depth `2`. |
| Object-choice budget | `--choice-depth=1`. |
| Automatic enum support/size | At least `5` strings and `2` distinct strings; at most `50` distinct strings (`enum_max_values=50` in the inferrer constructor). |

## Aggregating observed types

### Scalars and mixed types

| Observations at a location | Inferred type |
| --- | --- |
| Null | `null` |
| Booleans | `boolean`, separate from numbers |
| Integers entirely within `-2147483648` through `2147483647` | `integer` |
| Integers outside that range, floating-point values, or a mixture of integers and floating-point values | `double` |
| Strings | Temporal type, string enum, or `string`, as described below |
| Objects | Aggregated object/map or inferred object variants |
| Arrays | Array whose element schema aggregates all observed elements |

Incompatible groups form an untagged type union. The inferrer does not choose the
first observed type and discard later types. Numbers are consolidated into one
numeric type; booleans are not folded into that group.

For example, numbers and null produce:

```json
{"type": ["integer", "null"]}
```

Compound union members are placed in `definitions` and referenced from the type
array. Constrained primitive members, such as a nullable string enum, are also
defined separately: JSON Structure does not allow an `enum` to constrain an
entire type union.

If the document root itself is a union, the document uses `$root` to reference a
union definition. A union-valued property does not require the enclosing object
to use `$root`.

Large native JSON integers are not changed to `int64`: JSON Structure encodes
that type as a string. Using `double` preserves the numeric wire format, but does
not preserve an integer-only constraint or guarantee arbitrary integer precision.

### Requiredness and nullability

For each object family, a property is required exactly when it occurs in every
sample in that family. Its value does not affect that presence test.

- Present in every sample, sometimes null: required and nullable.
- Present in every sample, always null: required with type `null`.
- Missing from some samples, never null when present: optional, not nullable.
- Missing from some samples and sometimes null: optional and nullable.

Requiredness is recalculated inside each inferred variant. A property can
therefore be required in one variant and absent or optional in another.

### Arrays and empty objects

All arrays at the same inference location contribute their elements to a single
element inference pass. Empty arrays add no element evidence.

- Empty arrays plus arrays of objects infer the observed object element schema.
- Arrays containing incompatible element types infer an untagged element union.
- If every observed array is empty, the element type is `any`, not `string`.

If every object at a location is empty, the result is `map<any>`. Empty objects
mixed with nonempty objects make the observed properties optional unless variant
inference establishes a different applicable family.

## Temporal strings and enum discovery

These rules run on the string observations at the current location. Nulls and
other JSON types are handled as separate union members.

### Temporal recognition comes first

Strings are classified using regular expressions for:

- Datetimes shaped like `YYYY-MM-DDTHH:MM:SS`, optionally followed by fractional
  seconds and a `Z` or numeric offset.
- Dates shaped like `YYYY-MM-DD`.
- Times shaped like `HH:MM:SS`, optionally followed by fractional seconds and a
  `Z` or numeric offset.

A temporal type is inferred only if every observed string has the same temporal
classification. Mixed temporal and plain strings, or mixed temporal
classifications, remain `string`. They are not passed to enum discovery.

This prevents repeated dates from becoming closed lists of historical dates, and
prevents a temporal majority from excluding a minority of plain strings.
Recognition is pattern-based; it is not a full calendar or timezone validity
check.

### Automatic string enums

Only observations classified entirely as plain strings are considered. With
`--infer-enums`, every condition below must hold:

| Condition | Default threshold |
| --- | --- |
| Number of string observations | At least `5` |
| Number of distinct strings | At least `2` |
| Maximum number of distinct strings | `50` |
| Distinct strings / string observations | At most `0.1` |

The maximum distinct count and ratio are constructor settings, `enum_max_values`
and `enum_max_ratio`; the command exposes the enable/disable flag, not those
thresholds.

The denominator includes repeated string observations and excludes nulls and
other types. It is local to the property or array element family being inferred,
including any variant subdivision.

The ratio test is additional to the five-observation precheck. For example, two
distinct strings require at least 20 string observations under the defaults.
With 200 string observations, at most 20 distinct strings qualify. A field that
occurs in fewer records, or is divided into variants, has fewer observations
available for this calculation.

The complete candidate is rejected if any distinct string:

- Has length `36` and contains four hyphens, a deliberately broad UUID-like test.
- Matches the ID pattern `^[A-Z]{2,5}-[A-Z]{2,5}-[A-Z0-9]+$`.
- Matches the datetime pattern.
- Is longer than `50` characters.
- Contains `/` and is longer than `20` characters.
- Matches the numeric-string pattern `^-?\d+\.?\d*$`.

Accepted enum values are sorted. Single-value string observations do not produce
automatic enums. Automatic numeric and boolean enums are not discovered.

These eligibility filters are not the rules for discriminator labels. A URL can
be a valid choice label even when it would be rejected as an automatic enum
candidate.

## Detecting object variants

Choice detection is attempted only with `--infer-choices` and while the choice
depth budget remains. It examines the object observations at the current
location, not unrelated primitive values from the same mixed-type union.

### 1. Cluster by top-level field names

An object's field signature is the set of its top-level property names. It does
not include scalar values, scalar types, or flattened nested paths.

For two signatures, similarity is:

```text
J(A, B) = |A intersection B| / |A union B|
J(empty, empty) = 1
```

Initial greedy clustering compares each document with the first document of
each existing cluster. It joins the best qualifying cluster with similarity at
least `0.5`, or starts a new cluster.

Refinement performs up to `3` passes. A document moves only if another cluster's
representative improves its similarity by more than `0.1`. Empty clusters are
removed after a pass.

These clusters provide an initial structural hypothesis, not final variants.
A selected discriminator causes the documents to be regrouped by its values.

### 2. Filter candidate discriminator fields

A candidate must have a string, number, or boolean value in every object in the
current family, with at least two distinct values. Missing values, nulls, objects,
and arrays make that field ineligible as a discriminator for the whole family.

Native scalar identity is preserved. Boolean `true`, number `1`, and string
`"1"` are separate candidate values.

Two additional filters reject likely incidental values:

- Reject if both `distinct values / documents > 0.8` and
  `distinct values / cluster count > 3`. The cluster count is the one supplied
  to this detection pass; the single-cluster fallback uses `1`.
- Reject if any value's textual form matches a date/datetime-shaped
  `YYYY-MM-DD...` label or the hexadecimal UUID pattern.

The date-label filter specifically matches `\d{4}-\d{2}-\d{2}(?:T.*)?`.
The UUID filter requires hexadecimal groups of lengths `8-4-4-4-12`.

Other string labels do not have to be identifiers. MIME types, URLs, Unicode,
whitespace, and the empty string are eligible. Label spelling alone is not
sufficient evidence of a discriminator.

### 3. Look for supported required-versus-possible field differences

For each candidate, partition the documents by its value. For each value group:

```text
required fields = intersection of every document's signature
possible fields = union of every document's signature
cohesion = J(required fields, possible fields)
```

The direct structural test succeeds only if:

- Every group has at least `2` documents.
- Every group's cohesion is at least `0.5`.
- Every pair of groups has a field required in one group and never observed in
  the other, in at least one direction.

A successful candidate receives correlation score `1.0` and the unweighted mean
group cohesion as its structural-cohesion score.

This test can recognize a real conditional requirement even when shared metadata
makes the object signatures highly similar. Merely having a property required
in one group and optional in another does not satisfy its never-observed
condition.

### 4. Evaluate remaining candidates against the clusters

Candidates that did not pass the direct structural test take one of two paths.

#### Multiple-cluster correlation

There must be at least as many candidate values as clusters. The score is the
fraction of distinct candidate values whose documents all belong to one
cluster. It must be at least `0.9`.

This is a fraction of value groups, not a document-weighted accuracy measure.
Several values may map to the same initial cluster. Final regrouping can
therefore recover more variants than the initial clustering found.

#### Single-cluster structural analysis

This path looks for distinctions hidden by the initial similarity threshold.
It computes:

- **Consistency:** fraction of value groups with exactly one observed field
  signature.
- **Distinctness:** number of distinct representative signatures divided by the
  number of value groups. Each representative is the lexicographically smallest
  sorted signature in its group.
- **Inter-group similarity:** for each pair of value groups, the maximum Jaccard
  similarity between their observed signatures; then the unweighted mean over
  those group pairs. Using the most similar pair avoids treating optional-field
  differences alone as strong evidence.
- **Envelope-name evidence:** at least half the value groups have a required,
  group-exclusive field whose name matches the discriminator label
  case-insensitively. The matching field need not contain an object.
- **Nested-shape evidence:** the payload-shape test described below.

Before accepting a candidate, a sparse-binary-split filter rejects it when all
the following apply:

- There are exactly `2` value groups and no envelope-name evidence.
- At least one group has a group-exclusive required field.
- The average count of those fields, over groups with a nonempty exclusive set,
  is at most `1.5`.
- Inter-group similarity is greater than `0.6`.
- The smaller group has fewer than `5` samples.
- There is no strict-subset relationship between the two constant signatures
  after removing the discriminator field.

The subset exception accommodates inheritance-like cases such as a user and an
admin that adds permissions. The envelope exception accommodates explicitly
named payloads with few samples.

After that rejection test, a candidate is accepted if any condition holds:

- Inter-group similarity is less than `0.7`.
- Both consistency and distinctness are greater than `0.9`.
- There is envelope-name evidence.
- There is nested-shape evidence.

Its score starts at:

```text
max(1 - inter-group similarity, distinctness)
```

Envelope-name evidence raises that score to at least `0.95`; nested-shape evidence
sets it to `1.0`. Structural cohesion remains `0` on this path.

The `0.9` correlation threshold is therefore not a universal minimum for every
accepted discriminator.

### 5. Inspect nested payload shapes

The nested-shape test keeps the top-level field signature unchanged. Separately,
it records nested `(path, type)` observations at path lengths `2` and `3`.
Array positions use an `[]` path component, and integers and floating-point
values share the shape type `number`. Booleans remain distinct.

For each candidate value group:

- At least `2` documents are required.
- Required nested shapes are the intersection across its documents; possible
  shapes are the union.
- Considering only paths of length `2`, required-path versus possible-path
  Jaccard similarity must be at least `0.5`.

Every pair of groups must have a nested shape required in one and absent from
the other's possible shapes, in at least one direction.

The cohesion test discourages a coarse label, such as a version or region, from
grouping unrelated payloads simply because another label is more precise.
Differences deeper than the bounded walk are not evidence at that location.

### 6. Rank, regroup, or fall back

Eligible candidates are ranked in this order:

1. Higher correlation score.
2. Higher structural cohesion.
3. All-string labels before native numeric/boolean or mixed labels.
4. Field names that become `type` or `kind` after removing leading `_`, `$`, and
   `@` characters and lowercasing.
5. Lexicographically smaller original field name.

Field naming is a tie-breaker, not a requirement or a substitute for structural
evidence. Scores are heuristic rankings, not calibrated probabilities.

If the initial clustering has multiple clusters but no candidate, the detector
retries candidate analysis as if all documents belonged to one cluster. This
allows the single-cluster structural rules to recover a discriminator that did
not correlate sufficiently with the initial greedy partition.

A selected candidate is used to regroup all documents by discriminator value.
The single-cluster/fallback control-flow gate requires its score to be greater
than `0.3`.

Without a selected discriminator:

- One cluster yields an ordinary object, unless nested discriminator lookahead
  finds an envelope.
- Multiple clusters yield an undiscriminated-variant recommendation.
- The JSON Structure builder emits an untagged object-variant union for that
  recommendation only when all object samples are nonempty. If an empty object
  was observed, it falls back to ordinary object aggregation.

A detector recommendation and the final schema are consequently not identical
concepts.

## Nested discriminators and choice depth

Three different limits serve different purposes:

| Mechanism | Limit | Meaning |
| --- | --- | --- |
| Nested-shape evidence | Walk depth `3` | How far payload differences can support an outer discriminator at the current location. |
| Detector envelope lookahead | `2` nested object fields | How far the shared detector searches when reporting a nested discriminator. |
| `--choice-depth` | Default `1` | How many inferred object-variant levels the JSON Structure builder may emit along a branch. |

Envelope lookahead considers nonempty object-valued fields observed in at least
`80%` of the current documents. Candidate presence is then checked against the
nested object samples, still requiring a scalar discriminator in every one of
those samples. A nested multi-cluster candidate needs score at least `0.8`; a
nested single-cluster candidate needs score greater than `0.3`.

For JSON Structure generation, an envelope recommendation does not introduce a
wrapper or promote the nested selector to the root. Normal recursive aggregation
reaches the nested object at its actual wire location and runs inference there.
That recursion is not bounded by the detector's two-field lookahead.

Ordinary objects and arrays do not consume choice depth. Building a
discriminated or undiscriminated object-variant family consumes one level.
Mixed primitive-type unions do not consume a level.

Thus a choice inside an otherwise ordinary envelope can be the first choice
with `--choice-depth 1`. A choice inside one of its variants requires another
level. An outer CloudEvents `type` can already select different `data` schemas
at depth `1`; merely observing nested payload differences does not consume an
additional choice level.

## Justification of scores and cutoffs

A useful justification must separate what a number measures from why a particular
cutoff is appropriate. The formulas have identifiable mathematical meanings.
Most cutoffs express a conservative policy, but their exact values are not
established as optimal by the regression tests.

The distinctions used below are:

- **Derived:** the value or formula follows from set arithmetic, preserving
  observed data, or a representation constraint.
- **Policy:** the rule has a defensible purpose, but the exact constant or
  priority needs comparative evidence to justify it over alternatives.
- **Redundant:** with the current defaults and preceding acceptance rules, the
  check cannot reject an otherwise accepted candidate.

Passing the regression corpus supports retaining its intended distinctions. It
does not establish a false-positive rate, statistical confidence, or the optimal
value of an individual constant. In particular, score `0.95` does not mean
"95% confidence," and score `1.0` does not mean a discriminator is certainly
correct.

### What each computed score measures

| Score | Justification | Qualification |
| --- | --- | --- |
| Field-signature Jaccard similarity | Shared fields divided by all observed fields gives a symmetric, size-normalized overlap measure. Unrelated absent fields do not increase similarity. | Derived measure, policy choice of metric. It gives every field equal importance and can be inflated by shared metadata. |
| `J(empty, empty) = 1` | Two empty signatures have no observed structural difference. This convention also avoids division by zero. | It expresses equality of observations, not evidence for a useful variant. Pairwise distinguishing-shape checks are still needed. |
| Required/possible field cohesion | Because required fields are a subset of possible fields, this Jaccard score is exactly `required count / possible count`: the fraction of observed fields that are stable within the group. | It measures presence stability, not semantic coherence. Shared metadata can increase it. |
| Unweighted mean group cohesion | Every discriminator value gets equal influence, preventing a common variant from hiding a poorly modeled rare variant. | Policy weighting. It deliberately does not estimate accuracy for a randomly selected document; a two-document group has the same weight as a much larger group. |
| Multi-cluster correlation | The fraction of labels confined to one cluster measures whether knowing the label predicts a unique initial structural family. | Equal weighting protects rare labels, but permits one label spanning many documents to be discounted among many other labels. Initial clusters are themselves heuristic. |
| Signature consistency | The fraction of groups with one signature checks repeatability within a label, rather than only separation between labels. | Even a harmless optional field makes a group inconsistent. A singleton group is automatically consistent, so this is not a sample-confidence measure. |
| Signature distinctness | Distinct representative signatures divided by label count penalizes labels that merely rename the same apparent structure. | A deterministic representative prevents arbitrary set iteration, but still loses other signatures from variable groups. Distinctness alone cannot establish within-group coherence. |
| Mean of pairwise maximum inter-group similarities | Comparing the most similar observed signatures in each pair of groups makes it harder for optional-field omissions to create artificial separation. Averaging gives each pair equal influence. | Conservative against splits, but a single overlapping signature can hide an otherwise useful distinction. It is not a separation guarantee for every document. |
| `1 - inter-group similarity` | The complement puts structural difference on a scale where larger means more separation, consistent with the ranking direction. | Derived transformation of a heuristic overlap measure, not a probability that the labels denote different domain types. |
| `max(1 - inter-group similarity, distinctness)` | Either strong separation or distinct, stable-looking representatives can support a discriminator. Taking the maximum preserves either route instead of diluting it by averaging. | Policy combination. One strong component can mask a weak one; it does not require both to agree and does not incorporate sample size. Consistency is an acceptance gate on one path, not a term in this formula. |
| Direct structural-test score `1.0` | Supported groups, minimum cohesion, and a required-versus-never-observed difference for every pair provide explicit witnesses for a split even when top-level overlap is high. | Policy placement at the top of the ranking scale. It certifies that these finite-sample tests passed, not perfect correlation with initial clusters or future domain correctness. |
| Nested-shape score `1.0` | Required nested shape differences can establish distinctions hidden by identical envelope fields. A low top-level dissimilarity score should not suppress that evidence. | Policy placement at the same top rank as direct structural evidence. The bounded shape walk and support checks do not establish certainty. |
| Envelope-name floor `0.95` | A label matching an exclusive required payload field supplies an additional naming clue that simple field-overlap scores miss. The floor gives that clue high ranking priority. | The exact `0.95` has no mathematical derivation here. It can outrank a measured correlation below `0.95`, even though the two signals are not calibrated against each other. Treat it as a priority preference, not 95% confidence. |
| Structural-cohesion default `0` on other paths | It makes the extra direct-structural tie-break applicable only to candidates that passed that test. | This is an uncomputed/not-applicable placeholder, not a measurement that the other candidate has no cohesion. It creates a cross-path ranking preference. |

These scores share a numeric range, but not a common statistical interpretation.
The ranking is a combination of measured fractions and manually assigned
priority values.

### Why the detector cutoffs exist

The purpose of each cutoff is defensible separately from its exact tuning:

| Rule | Purpose and interpretation | Status of the exact value |
| --- | --- | --- |
| Initial Jaccard similarity `>= 0.5` | Requires at least half the combined field set to be shared, while allowing optional-field variation. For example, `{kind, id, email}` and `{kind, id, phone}` have similarity `0.5` and may initially cluster together. | Policy. Nothing about Jaccard makes `0.5` universally optimal; shared metadata can still merge true variants, which later tests must recover. |
| Refinement improvement `> 0.1` | Requires an absolute ten-percentage-point improvement before moving a document, reducing moves caused by minor representative differences. | Policy margin. It discourages churn but does not prove convergence or an optimal partition. |
| At most `3` refinement passes | Bounds repeated clustering work instead of iterating indefinitely. | Resource policy, not a confidence score. There is no proof that three passes are enough to converge. |
| Scalar discriminator presence in `100%` of the family | Every sample must supply a usable branch key; selecting a partly missing discriminator could otherwise drop or misroute records. | Derived from the current representation and no-data-loss requirement. Supporting missing selectors would require a representation change, not simply lowering a confidence threshold. |
| At least `2` discriminator values | A single value cannot divide the observations into alternative variants. | Derived minimum for a split, not empirical tuning. |
| ID rejection only when uniqueness `> 0.8` and values/clusters `> 3` | Near-unique labels with many more values than structural families are likely record IDs. Requiring both conditions avoids rejecting a repeated large category set solely because it has many labels. | Policy cutoffs. The conjunction has a clear purpose; neither `80%` nor the factor `3` is established as the best operating point. |
| At least `2` documents per group in direct/nested structural tests | Requires some repetition before a group-specific field pattern is treated as supported. | Minimal-replication policy, not statistical sufficiency or independence of observations. Other acceptance paths can still use fewer samples. |
| Group cohesion `>= 0.5` | Requires at least half the observed field names or payload paths to be present in every group member, rather than allowing a label to aggregate mostly unrelated optional structure. | Policy cutoff applied in addition to pairwise distinction. It can reject legitimate highly sparse families and can be inflated by common metadata. |
| A distinguishing required shape for every pair | Prevents a multi-value selector from being accepted on the strength of only one distinguishable pair while other groups remain indistinguishable by this test. | Derived interpretation of pairwise structural separation. It is intentionally stronger than merely different average field frequencies. |
| At least as many labels as initial clusters on the multi-cluster correlation path | A perfect label-to-cluster mapping needs enough labels to cover all clusters without splitting any label. | Conservative policy beyond what `0.9` correlation requires. Ten labels across eleven clusters could still score `0.9` if only one label spans two clusters, but this count guard rejects them on this path. |
| Multi-cluster correlation `>= 0.9` | Requires nearly all labels to predict one cluster, allowing a small fraction of labels to span imperfect initial clusters. | Policy tolerance. With ten labels, nine confined to one cluster meet the boundary exactly; that says nothing about the document count represented by the tenth. |
| Consistency and distinctness both `> 0.9` | Requires almost all groups to be internally constant and almost all representatives to differ. Requiring both avoids accepting either stable-but-identical groups or distinct representatives with widespread internal variation on this path. | Policy cutoffs. With two through ten groups, the strict comparison requires every group to satisfy each respective count; with eleven groups, ten can suffice. |
| Inter-group similarity `< 0.7` | Allows structurally separated label groups to be recognized even when optional fields prevent perfect signature consistency. | Policy cutoff. It permits less than 70% overlap on the particular pairwise-maximum measure; it is not 70% confidence. |
| Envelope-name matches in `>= 0.5` of groups | Allows a partial but repeated naming convention to support a split without requiring every variant to use it. | Policy quorum. With two groups, one matching group suffices, so this can be a weak clue and needs to be understood together with the exclusive-required-field condition. |
| Exactly `2` groups for the sparse-split veto | Targets the common false-positive pattern where two labels appear to differ only because of a few optional fields. | Policy scope. Noise can also affect larger label sets; this veto does not cover them. |
| Average exclusive-field count `<= 1.5` | Treats one exclusive field per nonempty exclusive set, or one in one set and two in another, as a small structural difference. | Policy cutoff with discrete-count meaning, not a statistical boundary. Groups with no exclusive fields are excluded from this average. |
| Sparse-split inter-group similarity `> 0.6` | Applies the veto only when the groups still share most of their observed structure. | Policy cutoff. Combined with acceptance below `0.7`, it creates a conditional veto band between `0.6` and `0.7` for sparse binary cases, rather than a second independent confidence estimate. |
| Smaller group has `< 5` samples for the sparse-split veto | Avoids drawing a binary distinction from a poorly represented group just because the other group has many samples. | Policy minimum. Reaching five samples only disables this veto; it does not prove the split. Earlier direct structural acceptance can also bypass this fallback veto. |

For the ID guard, 200 distinct IDs across 200 documents in three structural
clusters satisfy both rejection conditions. Fifteen category values repeated ten
times each do not: the uniqueness ratio is only `0.1`, even if initial clustering
has merged their structures. This explains the conjunction, not why a nearby
pair of cutoffs would be inferior.

The strict-subset and envelope-name exemptions from the sparse veto are
qualitative policies. They preserve inheritance-like and explicitly named
payload structures with few samples, at the cost of allowing occasional
coincidental subsets or name matches. The
[sparse, envelope, and subset regression examples](../test/test_choice_inference.py#L656)
support those distinctions; they do not calibrate every numeric boundary.

### Gates that currently add no filtering

Two apparent score thresholds are dominated by earlier acceptance rules:

**The `> 0.3` single-cluster/fallback gate.** Every accepted candidate from that
analysis already exceeds it:

- Direct structural acceptance assigns `1.0`.
- Similarity `< 0.7` implies `1 - similarity > 0.3`, and the score is at least
  that complement.
- The consistency/distinctness route requires distinctness `> 0.9`, and the score
  is at least distinctness.
- Envelope and nested-shape acceptance assign at least `0.95` and `1.0`,
  respectively.

The same reasoning applies to nested single-cluster analysis. The value `0.3`
is algebraically aligned with the `0.7` similarity cutoff, but it does not provide
an additional quality check in the current flow.

**The `>= 0.8` nested multi-cluster gate.** Its candidate producer has already
required multi-cluster correlation `>= 0.9`, or assigned `1.0` for direct
structural acceptance. With the current defaults, the `0.8` check cannot reject
such a candidate. It is not an extra 80% confidence requirement.

These observations describe the implementation, not instructions to remove the
checks without reviewing dependent behavior. The separate `80%` nested-object
presence rule below is not redundant for the same reason.

### Enum, coverage, and depth thresholds

| Rule | Justification | Qualification |
| --- | --- | --- |
| Automatic enum has at least `2` distinct strings | Avoids turning a constant observed in one sample population into a closed categorical domain. | Policy. A true singleton domain is possible, but observations alone do not establish it. Discriminator singleton enums serve a different, representational purpose. |
| Enum distinct/sample ratio `<= 0.1` | Requires at least ten observations per distinct string on average, favoring repeated categories over identifiers and free text. | Policy, not a per-value support requirement. Nineteen copies of one value and one copy of another qualify at 20 observations; no evidence establishes `0.1` as an optimal cutoff. |
| Enum precheck of at least `5` strings | Blocks very small samples if the configurable ratio is relaxed. | Redundant under defaults: two distinct values and ratio `<= 0.1` already require at least 20 strings. It is not an additional default-confidence guarantee. |
| At most `50` distinct enum strings | Bounds the size of generated closed lists and discourages treating large vocabularies as enums. | Schema-size/readability policy. Fifty is not a mathematically natural category limit; the ratio rule is stricter for a field with only 200 string observations. |
| Reject an enum string longer than `50` characters | Uses length as a conservative clue for prose, compound identifiers, or other open-ended content. | Policy proxy. Long legitimate symbols are possible, and short free text can still pass. This is separate from the 50-value cap. |
| Reject an enum string containing `/` when longer than `20` characters | Uses a path/URL-like spelling as evidence against a short closed symbol set while retaining short slash-containing categories. | Policy proxy. The exact length has no derivation from URL syntax or category statistics; short URLs can pass and long categorical labels can fail. |
| UUID-like enum length `36` with four hyphens; discriminator UUID groups `8-4-4-4-12` | Recognizes the conventional textual UUID layout to avoid treating identifiers as domain categories. | Format-derived sizes, not confidence scores. The enum check is deliberately looser and may reject non-UUID strings with that length/hyphen count. |
| ID-pattern prefix lengths `2` through `5` | Recognizes compact uppercase code prefixes such as those in the ID regression examples. | Pattern policy, not a universal identifier grammar. Temporal and numeric-string exclusions likewise favor avoiding accidental closed domains over recognizing every valid enum. |
| Temporal classification and requiredness need `100%` agreement within their applicable observations | A temporal-majority type or an almost-always-required property could reject an observed plain string or omission. | Derived sample-preservation requirement. Nullability is handled separately, so nulls do not weaken a presence requirement. |
| Nested-object presence `>= 80%` | Requires an envelope payload to be broadly shared while tolerating some records with no nonempty object at that field during detector lookahead. | Coverage policy, not a discriminator confidence score. Nested candidate presence is still checked against every retained nested object, and JSON Structure recursion independently reaches less frequent fields. |
| Shape walk depth `3` | Covers common envelope, payload-field, and immediate child/item shapes without making outer-selector evidence depend on arbitrarily deep detail. | Bounded-evidence/work policy. Three is a chosen budget, not proof that deeper distinctions are irrelevant. |
| Envelope lookahead depth `2` | Bounds the shared detector's search for a nested-selector hint. | Search-budget policy; it is not the JSON Structure builder's recursion limit. |
| Default choice depth `1` | Makes an initial object-variant interpretation available while requiring opt-in for additional choices inside variants. | Conservative output-complexity policy, not confidence that one level matches the domain's true depth. |

The signed 32-bit integer endpoints are representation boundaries, not heuristic
scores. The decision to generalize larger native numbers to `double` preserves
their JSON numeric representation; it does not establish precision or
integrality guarantees.

The 200-line fixture minimum is a coverage requirement, not a runtime inference
threshold or a statistically derived sufficient sample size.

### Why the tie-break order exists

The ordering is lexicographic rather than a weighted sum:

1. **Score before cohesion:** the selected evidence path establishes the primary
   rank; cohesion refines equal ranks rather than overriding that preference.
   This is a policy across signals with different meanings, not a learned
   weighting.
2. **Cohesion before label type or field spelling:** where it was computed,
   observed structural stability is preferred to representation convenience or
   naming conventions. An uncomputed zero still limits cross-path comparison.
3. **All-string labels next:** equal-scoring string selectors use the standard
   inline-choice representation and often produce more readable models than an
   equivalent numeric partition key. This is a representation preference, not
   evidence that a string field is semantically the correct discriminator.
4. **Normalized `type`/`kind` next:** these are conventional tag names and are a
   reasonable weak prior only after structural ranking ties. They are not
   required names and cannot make an ineligible field eligible.
5. **Original field name last:** lexical ordering supplies a reproducible final
   answer. Alphabetical precedence has no semantic justification as a measure of
   discriminator quality.

The current fixtures make these distinctions observable. The following values
are rounded to six decimal places and describe candidate analysis of those
fixtures, not calibrated confidence estimates:

| Fixture | Equal or competing candidates: score, structural cohesion | Deciding rule |
| --- | --- | --- |
| [Hierarchical discriminators](../test/json/choice_inference/test16_hierarchical_discriminators.jsonl) | `type`: `1.0, 0.877778`; `schema`: `1.0, 0.716667` | Higher measured cohesion selects `type`. |
| [Kafka envelope](../test/json/choice_inference/test37_kafka_envelope.jsonl) | `topic`: `1.0, 0`; `partition`: `1.0, 0` | All-string labels select `topic` over the native numeric partition. |
| [AWS events](../test/json/choice_inference/test46_aws_events.jsonl) | `detail-type`: `1.0, 0`; `source`: `1.0, 0` | Both have string labels and neither gets the `type`/`kind` name preference. `detail-type` wins alphabetically. |

In the AWS example, five narrower variants versus four broader variants is not
itself a ranking criterion. The scores do not establish that the finer model is
better; that outcome also depends on the final tie-break. Renaming equivalent
candidate fields can change that choice. This is a limitation to evaluate, not
evidence that the numeric scores identify the best domain model.

### What would justify the policy constants empirically

A stronger justification than regression compatibility would require:

1. Labeled datasets specifying acceptable and unacceptable splits, including
   ambiguous cases where several discriminators are reasonable.
2. Evaluation held out by message/schema family, not just random rows from the
   same expanded JSONL fixture. Near-duplicate generated records are not
   independent evidence of generalization.
3. Explicit costs for false choices, missed choices, overconstrained schemas,
   and schemas that accept mismatched payloads.
4. Comparisons with nearby cutoffs and ablations of the boosts, maximum-score
   combination, group weighting, and name-based tie-breaks.
5. Reported detection and instance-validation results on those held-out families,
   alongside the existing source-preservation and conformance checks.

Until that evidence exists, these constants can be defended as explicit,
regression-compatible policies, but not as optimal thresholds or statistical
confidence levels. A documentation justification must not imply otherwise.

## Representing variants

All variant properties are inferred from every sample assigned to that variant,
using the same recursive aggregation as ordinary objects.

### All-string discriminator: inline choice

The output contains:

- An abstract object base.
- A `choice` with `$extends` pointing to that base and `selector` naming the
  discriminator property.
- Literal discriminator strings as choice keys.
- Object definitions for variants, referenced by the choices and extending the
  same base.

The selector property is a string in the base. Choice selection enforces its
presence; it is not added to the base's `required` list. Variants do not redeclare
the selector property.

A non-selector property is factored into the base only if it exists in every
variant, has an exactly equal inferred property schema, and has the same
required/optional status in every variant. Exact equality includes names and
references, not just semantic type equivalence. A common required property is
required in the base; a common optional property remains optional.

A label matching a payload field name is not a reason to suppress the choice.
For example, a CQRS object with `messageType: "command"` still needs its
variant-specific command and payload requirements.

### Native or mixed discriminator types: untagged union

If any discriminator label is not a string, every branch remains an ordinary
object with the original discriminator property. That property has its native
primitive type and a singleton `enum` containing the actual label.

For example, a boolean branch constrains `active` with:

```json
{"type": "boolean", "enum": [true]}
```

These singleton enums express branch identity, not automatic low-cardinality
discovery. They are emitted even without `--infer-enums`. No string conversion or
extra object wrapper is introduced.

The branches are referenced by an untagged type union. They do not use the inline
string-selector representation or the shared abstract-base factoring above.

### No discriminator: untagged object-variant union

When structural clusters justify separate nonempty object families but no
discriminator was selected, each cluster becomes an object definition. Their
references form an untagged union. No synthetic selector is invented.

These are type unions, not an exclusive `oneOf`: overlapping branches are not
made mutually exclusive.

## Names and JSON wire compatibility

Property and definition identifiers use ASCII letters, digits, and underscores,
with a leading letter or underscore.

- Existing valid property names are reserved first.
- Other names are sanitized and uniquified with suffixes such as `_1` and `_2`.
- Renamed properties preserve their original JSON names in `altnames.json`.
- Variant property-name allocation considers the complete family so a collision
  is handled consistently across variants.
- A document-wide definition-name registry prevents different labels or nested
  types from overwriting one another.

For example, distinct properties `a-b` and `a_b` remain distinct even though
sanitization alone would map both to `a_b`. Unicode labels can have colliding
sanitized definition names without colliding references.

Choice keys retain the literal string labels, including Unicode, spaces, and
empty strings. Sanitizing a definition identifier does not sanitize its choice
label or rewrite input data.

## Worked example: mixed primitive values

The [mixed-primitives fixture](../test/json/choice_inference/test50_mixed_primitives.jsonl)
contains objects such as:

```json
{"key": "string_val", "value": "hello"}
{"key": "number_val", "value": 42}
{"key": "float_val", "value": 3.14159}
{"key": "bool_true", "value": true}
{"key": "null_val", "value": null}
{"key": "array_val", "value": [1, 2, 3]}
{"key": "object_val", "value": {"nested": "data"}}
```

With choices enabled and automatic enums disabled, the
[reference schema](../test/json/choice_inference/test50_mixed_primitives-ref-choices.struct.json)
is an ordinary root object, not a root choice:

- Every record has the same top-level field signature, `{key, value}`.
- Scalar payload-type differences alone do not satisfy the nested structural
  discriminator test. In particular, groups containing strings, numbers, and
  booleans do not have distinguishing nested field paths.
- `key` therefore remains a string, not an inferred selector.
- The incompatible observations form a union on `value` instead.

The property schema is:

```json
{
  "type": [
    "boolean",
    "double",
    "string",
    {"$ref": "#/definitions/Document_value"},
    {"$ref": "#/definitions/Document_value_array"},
    "null"
  ]
}
```

The object definition requires its observed `nested` string property; the array
definition has integer elements. Both `key` and `value` are required at the root,
including when `value` is null. The enclosing object does not need `$root`
because only its property is a union.

## Representative regression cases

The names below refer to checked-in fixtures, not special-case logic in the
inferrer.

| Fixture | Expected interpretation |
| --- | --- |
| [Sparse data](../test/json/choice_inference/test2_sparse_data.jsonl) | One object family with optional fields, not variants inferred from every omission. |
| [No selector](../test/json/choice_inference/test4_no_selector.jsonl) | Untagged object variants can preserve distinct person/company requirements without inventing a discriminator. |
| [Multiple potential discriminators](../test/json/choice_inference/test14_two_potential_discriminators.jsonl) | `type` selects standard, premium, and trial structures rather than using a crosscutting region. |
| [Boolean discriminator](../test/json/choice_inference/test18_boolean_discriminator.jsonl) | Native boolean branch constraints, not an inline string selector. |
| [MIME labels](../test/json/choice_inference/test25_content_type_mime.jsonl) | Literal `contentType` labels select six variants despite containing slashes. |
| [CQRS](../test/json/choice_inference/test26_cqrs_command_query.jsonl) | A discriminator matching a payload field name does not remove payload requirements. |
| [Unicode labels](../test/json/choice_inference/test30_unicode_discriminators.jsonl) | Distinct wire names and variant references survive identifier collisions. |
| [High overlap](../test/json/choice_inference/test34_high_overlap_subtle_diff.jsonl) | International shipments retain required customs fields despite sharing most fields with domestic shipments. |
| [Kafka envelope](../test/json/choice_inference/test37_kafka_envelope.jsonl) | `topic` selects payload shapes; an always-present nullable `key` remains required. |
| [CloudEvents](../test/json/choice_inference/test38_cloudevents.jsonl) | Outer `type` selects five variant-specific `data` schemas at the first choice level. |
| [Empty label](../test/json/choice_inference/test45_empty_discriminator_value.jsonl) | The empty string is retained as a real choice label. |
| [AWS events](../test/json/choice_inference/test46_aws_events.jsonl) | `detail-type` selects five event shapes rather than grouping them into four broader `source` families. |
| [Kubernetes](../test/json/choice_inference/test48_kubernetes_resources.jsonl) | An empty-only Deployment containers array has element type `any`; Pod container elements use their observed object fields. |
| [Mixed primitives](../test/json/choice_inference/test50_mixed_primitives.jsonl) | One object with a required, union-valued `value` property. |

## Limitations

- Sample coverage controls the result. Unseen categories, optional fields, and
  payload forms cannot be recovered from absent evidence. Enabling enum
  inference can reject future categories even when the observed ratio qualifies.
- A label can correlate accidentally with structure. Presence, support, ID
  filtering, and cohesion checks reduce this risk but do not establish meaning.
- Greedy clustering uses representative documents. Candidate tie-breaking is
  explicit and current corpus tests check reversed-record output equality, but
  arbitrary inputs are not guaranteed to have a globally optimal or
  order-independent partition.
- The detector chooses one discriminator at a location. It does not construct
  composite discriminators for independent axes.
- There is no global minimum of 200 runtime samples. That is a regression-fixture
  requirement. Some detector paths accept very small samples; the two-document
  support rule applies to the direct and nested structural tests, not every path.
- Temporal recognition is syntactic. Numeric inference also generalizes:
  `double` does not enforce that originally integral timestamps stay integral,
  and cannot promise precision for arbitrarily large integers.
- Inference does not discover arbitrary numeric bounds, string lengths,
  uniqueness constraints, or a complete business validation contract. It does
  not emit closed-object restrictions merely because no extra fields appeared.
- Schema-validator success alone is not proof of correct inference or complete
  standards conformance. Original-record and negative-instance checks are also
  needed.

## Changing the heuristics

Keep the distinction between changing evidence, changing detection, and changing
schema representation. Do not edit fixture data merely to retain an earlier
expected result.

Relevant tests:

- [Choice detection regressions](../test/test_choice_inference.py): expected
  detector outcomes, sparse-data counterexamples, cluster membership, native
  discriminator identity, and Avro compatibility.
- [JSON Structure inference tests](../test/test_json2s_inference.py): complete
  schema references, all-record validation in the four flag combinations,
  reversed-record checks, and focused positive/negative probes.
- [Shared inference and XML tests](../test/test_schema_inference.py) and
  [Avro inference tests](../test/test_json2a_inference.py): behavior shared with
  other entry points.

The JSON Structure tests supplement SDK checks for union/enum legality,
identifier validity, and reference resolution. Their instance-validation helper
uses scoped JSON wire aliases and preserves referenced constraints that the
SDK's type-reference expansion otherwise drops. Those adaptations do not change
source records or the generated schema.

When changing a threshold or rule:

1. Add a focused regression demonstrating the intended distinction and a nearby
   case that should remain conservative.
2. Validate every original record against the inferred schemas in all four
   choice/enum configurations before updating references.
3. Inspect changes to selected discriminators, variant counts, requiredness, and
   accepted/rejected instances, not just snapshot differences.
4. Check record-order and hash-seed stability, plus dependent Avro/XML behavior
   when shared detection changes.
5. Explicitly regenerate and review affected reference schemas; tests must not
   rewrite them.
6. Update this document when the implementation's rules or defaults change.

See [contribution guidance](../CONTRIBUTING.md) for the adjacent reference-file
conventions and semantic-validation workflow.
