# Part of suite.sh, which sources it: which tests take too long. It has a file of its own so
# that TestTheTimeCheck in internal/architecture can run it. docs/notes/test-suites.md says how it judges.
# It uses $module, $out, $skip, and $limits, the list of the slow tests.
seconds() { # results: the time, the package and the name of each top-level test that passed or was skipped
	# go test leaves subtests that ran in parallel out of the time of their test. So this is what passed from
	# the start of the test to its end, but for the time in which it was paused itself, or the time of go test
	# if that is more. Beside the others it has the waits of subtests for a free slot. On its own there are none.
	jq -rs --arg m "$module" '
		def at: .Time | (.[:19] + "Z" | fromdate) + ("0" + (.[19:] | match("^([.][0-9]+)?").string) | tonumber);
		map(select(.Test != null and (.Test | contains("/") | not) and (.Action | IN("run", "pause", "cont", "pass", "skip")))) |
		group_by([.Package, .Test])[] | select(any(.Action | IN("pass", "skip"))) |
		([(map(.Elapsed // 0) | add), (map(if .Action | IN("run", "cont") then -at else at end) | add)] | max) as $took |
		"\($took * 100 | round / 100) .\(.[0].Package | ltrimstr($m)) \(.[0].Test)"' "$@"
}
judge() { # the job, its results: a line for each test over its limit
	# Only a test over twice its limit can fail, and but for chance none is quicker beside the others than
	# on its own. So only one that took more than that beside them runs again.
	name=$1
	shift
	mkdir -p "$out/times" "$out/alone"
	seconds "$@" > "$out/took"
	: > "$out/over"
	awk -v over="$out/over" 'NR == FNR { if ($1 !~ /^#/) limit[$2, $3] = $1; next }
		{ may = ($2, $3) in limit ? limit[$2, $3] : 5 }
		$1 > 2 * may { print $0, may > over; next }
		$1 > may { print "WARNING: " $3 " in " $2 " took " $1 " s beside the others and was not run again on its own; its limit is " may " s" }
	' "$limits" "$out/took" > "$out/times/$name"
	while read -r took package test may; do
		alone=$out/alone/$test$(echo "${package#.}" | tr / .)
		go test -json -count=1 -timeout=9m -parallel=8 $skip -run "^$test\$" "$package" < /dev/null > "$alone" 2> "$alone.err" || :
		again=$(seconds "$alone" | cut -d ' ' -f 1)
		if [ -z "$again" ]; then
			echo "FAILED: $test in $package took $took s beside the others and did not pass on its own: $alone"
			continue
		fi
		# Up to twice the limit it can be the load of the machine.
		verdict=$(awk -v t="$again" -v may="$may" 'BEGIN { print (t > 2 * may ? "TOO SLOW" : t > may ? "WARNING" : "in time") }')
		echo "$verdict: $test in $package took $took s beside the others and $again s on its own; its limit is $may s"
	done < "$out/over" >> "$out/times/$name"
}
verdicts() { # prints the lines of all jobs, and fails for more than warnings
	cat "$out"/times/*
	if grep -qE '^(TOO SLOW|FAILED)' "$out"/times/*; then
		echo "a test takes more than twice its limit, or failed on its own: docs/notes/test-suites.md" >&2
		return 1
	fi
}
