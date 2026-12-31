{{/*
Stack-level node placement contract.

An umbrella chart may set global.nodeSelector (map) and
global.nodeAffinity.matchExpressions (list); Helm propagates them to every
subchart as .Values.global. Final placement = global ∧ local: globals merge
in and local values win key conflicts. ignoreGlobalNodePlacement=true opts the
component out of the globals entirely.
*/}}

{{- define "scheduler-for-sail.stackNodeSelector" -}}
{{- $local := .Values.nodeSelector | default dict -}}
{{- $global := dict -}}
{{- if and (not .Values.ignoreGlobalNodePlacement) .Values.global -}}
{{- $global = .Values.global.nodeSelector | default dict -}}
{{- end -}}
{{- $merged := mergeOverwrite (deepCopy $global) $local -}}
{{- if $merged }}{{ toYaml $merged }}{{ end -}}
{{- end -}}

{{/*
stackAffinity renders the complete pod affinity value: the chart's local
`affinity` knob with any global matchExpressions appended into every rendered
nodeSelectorTerm. When no local terms exist and globals provide expressions,
a single term is created from them.
*/}}
{{- define "scheduler-for-sail.stackAffinity" -}}
{{- $exprs := list -}}
{{- if and (not .Values.ignoreGlobalNodePlacement) .Values.global .Values.global.nodeAffinity -}}
{{- $exprs = .Values.global.nodeAffinity.matchExpressions | default list -}}
{{- end -}}
{{- $local := .Values.affinity | default dict | deepCopy -}}
{{- if $exprs -}}
{{- $terms := dig "nodeAffinity" "requiredDuringSchedulingIgnoredDuringExecution" "nodeSelectorTerms" list $local -}}
{{- if $terms -}}
{{- range $term := $terms -}}
{{- $_ := set $term "matchExpressions" (concat ($term.matchExpressions | default list) $exprs) -}}
{{- end -}}
{{- else -}}
{{/* No local required terms: preserve any other local affinity content
     (preferred rules, anti-affinity) and only add the required section. */}}
{{- $na := dig "nodeAffinity" dict $local -}}
{{- $_ := set $na "requiredDuringSchedulingIgnoredDuringExecution" (dict "nodeSelectorTerms" (list (dict "matchExpressions" $exprs))) -}}
{{- $_ := set $local "nodeAffinity" $na -}}
{{- end -}}
{{- end -}}
{{- if $local }}{{ toYaml $local }}{{ end -}}
{{- end -}}
