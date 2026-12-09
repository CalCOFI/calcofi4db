# bottle profiles on a 1 m grid: linear between bottles, never beyond them ---------------------------
#
# Rasmus Swalethorp (2026-12-07) asked for every bottle cast's variables on the same 1 m grid as the
# CTD bins, so a layer mean from a 1950s cast compares with one from a CTD: "linearly to 1 m between
# bottle depths only", never extrapolated above the shallowest or below the deepest bottle (the
# rule behind the bottle nitracline, profile_threshold_depth()). The two functions here are that
# rule and the per-cast description of the sampling a user needs to weight a cast (how many
# bottles, the largest gap between two of them). Both work on tidy long rows, one group per cast x
# measurement_type, so a bottle with a temperature but no oxygen still brackets temperature.

#' Interpolate bottle profiles linearly to a 1 m grid, between bottles only
#'
#' Each group of `data` (one cast x one variable, by default `cast_key` x `measurement_type`) is
#' one profile. Its samples are cleaned by the rule every profile function here follows
#' ([ctd_mld()], [profile_threshold_depth()]): a value its provider flags 8 or 9 is dropped (the
#' quality code normalized, `"8.0"` == `"8"`), as are missing and non-finite values and missing
#' depths; samples sharing a depth are averaged. The profile is then interpolated linearly to every
#' grid depth `k * step_m` (integer `k`) from its shallowest to its deepest remaining sample,
#' inclusive, and to nothing outside them: no extrapolation above the shallowest or below the
#' deepest bottle. A grid depth that is a sample depth carries the sample's value exactly. A profile
#' with one remaining sample yields that one depth (if it lies on the grid) and nothing else.
#'
#' Cleaning is per group, so a NULL in one variable removes that bottle from that variable's
#' profile only.
#'
#' @param data data frame, tidy long: one row per bottle x variable.
#' @param group character: the columns that identify one profile.
#' @param depth,value,qual names of the depth (m, positive down), value and quality-code columns;
#'   `qual = NULL` when there are no codes.
#' @param step_m grid spacing (m), default 1.
#' @return tibble, one row per group x grid depth, ordered by group then depth: the `group`
#'   columns, `depth_m`, `value`, `gap_m` (the distance between the two samples that bracket the
#'   depth; 0 at a sample depth) and `at_sample` (`TRUE` where the depth is a sample's).
#' @seealso [profile_sampling()] for each profile's number of samples and largest gap.
#' @export
#' @concept profile_interp
#' @importFrom tibble as_tibble
#' @examples
#' d <- data.frame(cast_key = "c1", measurement_type = "temperature",
#'                 depth_m = c(0, 10, 30), measurement_value = c(16, 15, 11))
#' profile_interp_1m(d)   # 31 rows, 0 to 30 m; 13 at 20 m
profile_interp_1m <- function(data, group = c("cast_key", "measurement_type"),
                              depth = "depth_m", value = "measurement_value",
                              qual = "measurement_qual", step_m = 1) {
  p <- .profile_clean(data, group, depth, value, qual)
  stopifnot(is.numeric(step_m), length(step_m) == 1, step_m > 0)
  eps <- 1e-9
  n   <- nrow(p)
  # segments: each sample and the next one in the same group; grid depths k * step_m in [z0, z1)
  nxt <- c(p$g[-1] == p$g[-n], FALSE)
  if (n == 0) nxt <- logical()
  i0  <- which(nxt)
  z0 <- p$z[i0]; z1 <- p$z[i0 + 1]; v0 <- p$v[i0]; v1 <- p$v[i0 + 1]
  k0 <- ceiling(z0 / step_m - eps); k1 <- ceiling(z1 / step_m - eps)
  ns <- pmax(k1 - k0, 0)
  seg <- rep(seq_along(i0), ns)
  k   <- k0[seg] + sequence(ns) - 1
  zk  <- k * step_m
  vk  <- v0[seg] + (zk - z0[seg]) * (v1[seg] - v0[seg]) / (z1[seg] - z0[seg])
  # a grid depth within eps of a sample takes the sample's value exactly
  at0 <- abs(zk - z0[seg]) < eps
  vk[at0] <- v0[seg][at0]
  gk  <- (z1 - z0)[seg]
  gk[at0] <- 0
  # the deepest sample of each group, when it lies on the grid (the half-open segments stop short)
  il  <- which(!nxt)
  on  <- abs(p$z[il] / step_m - round(p$z[il] / step_m)) < eps
  il  <- il[on]
  out_i <- c(i0[seg], il)
  out <- p[out_i, c("g", group), drop = FALSE]
  out$depth_m   <- c(zk, round(p$z[il] / step_m) * step_m)
  out$value     <- c(vk, p$v[il])
  out$gap_m     <- c(gk, rep(0, length(il)))
  out$at_sample <- c(at0, rep(TRUE, length(il)))
  out <- out[order(out$g, out$depth_m), , drop = FALSE]
  out$g <- NULL
  rownames(out) <- NULL
  tibble::as_tibble(out)
}

#' The sampling of each bottle profile: number of bottles, largest gap, depth range
#'
#' Per group of `data` (one cast x one variable by default), after the cleaning of
#' [profile_interp_1m()] (flags 8/9, missing and non-finite values dropped, shared depths merged):
#' the number of distinct sample depths, the largest distance between two consecutive ones, and the
#' shallowest and deepest. These are what a user needs to flag or weight a cast's 1 m profile
#' (Rasmus Swalethorp, 2026-12-07); `gap_max_m` is `NA` for a profile of one sample. Optional
#' `layers` (named list of `c(top, bottom)` in m) add, per layer, the number of samples inside it
#' (`n_<name>`) and the largest gap among the segments that overlap it (`gap_max_<name>`, the
#' segment's full length, `NA` when no segment overlaps the layer).
#'
#' @inheritParams profile_interp_1m
#' @param layers optional named list of depth ranges `c(top, bottom)` (m).
#' @return tibble, one row per group: the `group` columns, `n_samples`, `gap_max_m`,
#'   `depth_min_m`, `depth_max_m`, then the layer columns.
#' @export
#' @concept profile_interp
#' @importFrom tibble as_tibble
#' @examples
#' d <- data.frame(cast_key = "c1", measurement_type = "temperature",
#'                 depth_m = c(0, 10, 30, 75), measurement_value = c(16, 15, 11, 9))
#' profile_sampling(d, layers = list(l0_50 = c(0, 50)))
profile_sampling <- function(data, group = c("cast_key", "measurement_type"),
                             depth = "depth_m", value = "measurement_value",
                             qual = "measurement_qual", layers = NULL) {
  p <- .profile_clean(data, group, depth, value, qual)
  stopifnot(is.null(layers) || (is.list(layers) && !is.null(names(layers)) &&
    all(vapply(layers, function(l) is.numeric(l) && length(l) == 2 && l[1] <= l[2], logical(1)))))
  n   <- nrow(p)
  first <- !duplicated(p$g)
  out <- p[first, c("g", group), drop = FALSE]
  gi  <- match(p$g, out$g)
  out$n_samples   <- as.integer(tabulate(gi, nbins = nrow(out)))
  out$depth_min_m <- as.numeric(tapply(p$z, gi, min))
  out$depth_max_m <- as.numeric(tapply(p$z, gi, max))
  same <- if (n > 1) c(p$g[-1] == p$g[-n], FALSE) else rep(FALSE, n)
  gap  <- ifelse(same, c(p$z[-1], NA)[seq_len(n)] - p$z, NA_real_)
  seg_max <- function(keep) {
    x <- ifelse(keep, gap, NA_real_)
    r <- suppressWarnings(as.numeric(tapply(x, gi, max, na.rm = TRUE)))
    r[!is.finite(r)] <- NA_real_
    r
  }
  out$gap_max_m <- seg_max(same)
  for (nm in names(layers)) {
    l <- layers[[nm]]
    inside <- p$z >= l[1] & p$z <= l[2]
    out[[paste0("n_", nm)]] <- as.integer(tabulate(gi[inside], nbins = nrow(out)))
    z_next <- c(p$z[-1], NA)[seq_len(n)]
    overlap <- same & z_next > l[1] & p$z < l[2]
    out[[paste0("gap_max_", nm)]] <- seg_max(overlap)
  }
  out <- out[, c(group, "n_samples", "gap_max_m", "depth_min_m", "depth_max_m",
                 setdiff(names(out), c("g", group, "n_samples", "gap_max_m", "depth_min_m", "depth_max_m"))),
             drop = FALSE]
  rownames(out) <- NULL
  tibble::as_tibble(out)
}

# the samples of every group: flagged (8/9), missing and non-finite values and missing depths
# dropped, shared depths averaged, sorted by group then depth; `g` is an integer group id
.profile_clean <- function(data, group, depth, value, qual) {
  stopifnot(is.data.frame(data), is.character(group), length(group) >= 1,
            all(c(group, depth, value) %in% names(data)),
            is.null(qual) || qual %in% names(data))
  v <- as.numeric(data[[value]])
  if (!is.null(qual)) v <- .drop_flagged(v, data[[qual]])
  z <- as.numeric(data[[depth]])
  ok <- !is.na(z) & !is.na(v) & is.finite(v) & is.finite(z)
  keys <- as.data.frame(data[ok, group, drop = FALSE])
  z <- z[ok]; v <- v[ok]
  empty <- cbind(keys[0, , drop = FALSE], data.frame(g = integer(), z = numeric(), v = numeric()))
  if (!length(z)) return(empty)
  # an integer id per group, in the groups' sort order
  gk <- do.call(paste, c(lapply(keys, as.character), sep = "\r"))
  ug <- sort(unique(gk))
  g  <- match(gk, ug)
  # shared depths averaged within a group
  gz <- paste(g, format(z, digits = 15, scientific = FALSE), sep = "\r")
  first <- !duplicated(gz)
  idx <- match(gz, gz[first])
  vm  <- as.numeric(tapply(v, idx, mean))
  out <- keys[first, , drop = FALSE]
  out$g <- g[first]; out$z <- z[first]; out$v <- vm
  out <- out[order(out$g, out$z), , drop = FALSE]
  rownames(out) <- NULL
  out
}
