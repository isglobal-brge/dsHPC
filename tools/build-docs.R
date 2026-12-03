#!/usr/bin/env Rscript
# Run from a package checkout. Build locally; no deployment or network mutation.
options(warn = 2)
root <- normalizePath(getwd())
pkg <- pkgdown::as_pkgdown(root)
site <- pkg$dst_path
pkgdown::build_site(root, examples = FALSE, preview = FALSE, install = FALSE,
                   new_process = FALSE, quiet = TRUE)
# README links serve both the source checkout and the local site. Materialize
# linked source guides and examples; translate article/NEWS links for the site.
articles <- setNames(pkg$vignettes$file_out, pkg$vignettes$file_in)
rendered <- character()
repeat {
  changed <- FALSE
  pages <- list.files(site, "[.]html$", recursive = TRUE, full.names = TRUE)
  for (page in pages) {
    html <- xml2::read_html(page)
    nodes <- xml2::xml_find_all(html, ".//*[@href or @src]")
    page_changed <- FALSE
    for (node in nodes) {
      for (attr in c("href", "src")) {
        href <- xml2::xml_attr(node, attr)
        if (is.na(href) || !nzchar(href) || grepl("^(#|/|[A-Za-z][A-Za-z0-9+.-]*:)", href)) next
        path <- sub("[?#].*$", "", href)
        fragment <- substring(href, nchar(path) + 1L)
        relative_page <- substring(page, nchar(site) + 2L)
        relative <- file.path(dirname(relative_page), utils::URLdecode(path))
        relative <- sub("^[.]/", "", relative)
        target <- file.path(dirname(page), utils::URLdecode(path))
        if (file.exists(target)) next
        article_target <- if (relative %in% names(articles)) articles[[relative]] else NULL
        if (is.null(article_target) && relative == "NEWS.html") article_target <- "news/index.html"
        if (!is.null(article_target)) {
          # These source links originate in top-level README/policy pages.
          stopifnot(dirname(relative_page) == ".")
          xml2::xml_set_attr(node, attr, paste0(article_target, fragment))
          page_changed <- TRUE
          next
        }
        source <- file.path(root, relative)
        if (grepl("[.]html$", source)) source <- sub("[.]html$", ".md", source)
        if (!file.exists(source)) next
        dir.create(dirname(target), recursive = TRUE, showWarnings = FALSE)
        if (grepl("[.]md$", source, ignore.case = TRUE)) {
          rmarkdown::pandoc_convert(
            source,
            from = "markdown",
            to = "html5",
            output = target,
            options = c("--standalone", "--metadata", paste0("title=", tools::file_path_sans_ext(basename(source))))
          )
          # Supplementary guides use source-relative Markdown links.
          extra <- xml2::read_html(target)
          links <- xml2::xml_find_all(extra, ".//a[@href]")
          for (link in links) {
            value <- xml2::xml_attr(link, "href")
            if (!grepl("^([A-Za-z][A-Za-z0-9+.-]*:|/|#)", value)) {
              xml2::xml_set_attr(link, "href", sub("[.]md(#|$)", ".html\\1", value))
            }
          }
          xml2::write_html(extra, target)
        } else {
          stopifnot(file.copy(source, target, overwrite = TRUE))
        }
        rendered <- c(rendered, relative)
        changed <- TRUE
      }
    }
    if (page_changed) xml2::write_html(html, page)
  }
  if (!changed) break
}
missing <- character()
for (page in list.files(site, "[.]html$", recursive = TRUE, full.names = TRUE)) {
  html <- xml2::read_html(page)
  links <- xml2::xml_attrs(xml2::xml_find_all(html, ".//*[@href or @src]"))
  for (attrs in links) {
    for (href in unname(attrs[names(attrs) %in% c("href", "src")])) {
      if (!nzchar(href) || grepl("^(#|/|[A-Za-z][A-Za-z0-9+.-]*:)", href)) next
      path <- utils::URLdecode(sub("[?#].*$", "", href))
      if (!file.exists(file.path(dirname(page), path))) missing <- c(missing, paste(page, href))
    }
  }
}
if (length(missing)) stop("Broken local links:\n", paste(unique(missing), collapse = "\n"))
cat("PASS: ", pkg$package, "; no build warnings or broken local links.\n", sep = "")
