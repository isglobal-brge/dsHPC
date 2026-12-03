// Nextflow 24.10.4: a deliberately tiny local workflow, no shell interpolation.
import groovy.json.JsonOutput

workflow {
    def request = params.dshpc
    def values = new File(request.inputs.table.path).readLines().drop(1).collect { it.toDouble() }
    def metrics = [rows: values.size(), total: values.sum() * request.params.scale]
    new File(request.output_dir, 'metrics.json').text = JsonOutput.toJson(metrics)
}
