# bottle profiles on a 1 m grid (profile_interp_1m) and their sampling (profile_sampling):
# linear between bottles only, never extrapolated; one fixture per rule

btl <- function(z, v, q = NA, cast = "c1", type = "temperature")
  data.frame(cast_key = cast, measurement_type = type, depth_m = z, measurement_value = v,
             measurement_qual = q, stringsAsFactors = FALSE)

test_that("profile_interp_1m: linear between bottles, exact at the bottles", {
  r <- profile_interp_1m(btl(c(0, 10, 30), c(16, 15, 11)))
  expect_named(r, c("cast_key", "measurement_type", "depth_m", "value", "gap_m", "at_sample"))
  expect_equal(r$depth_m, 0:30)
  expect_equal(r$value[r$depth_m %in% c(0, 10, 30)], c(16, 15, 11))
  expect_equal(r$value[r$depth_m == 5], 15.5)
  expect_equal(r$value[r$depth_m == 20], 13)
  expect_equal(r$at_sample, r$depth_m %in% c(0, 10, 30))
  expect_equal(r$gap_m[r$depth_m %in% c(0, 10, 30)], c(0, 0, 0))
  expect_equal(unique(r$gap_m[r$depth_m > 0 & r$depth_m < 10]), 10)
  expect_equal(unique(r$gap_m[r$depth_m > 10 & r$depth_m < 30]), 20)
})

test_that("profile_interp_1m: never extrapolates above the shallowest or below the deepest bottle", {
  r <- profile_interp_1m(btl(c(12, 20, 48), c(14, 13, 9)))
  expect_equal(range(r$depth_m), c(12, 48))
  expect_equal(nrow(r), 37L)
  # a fractional end bottle: the grid stops at the last whole metre inside the bottles
  r <- profile_interp_1m(btl(c(2.5, 7.5), c(10, 5)))
  expect_equal(r$depth_m, 3:7)
  expect_equal(r$value, c(9.5, 8.5, 7.5, 6.5, 5.5))
  expect_false(any(r$at_sample))
})

test_that("profile_interp_1m: a single-bottle cast yields only that depth", {
  r <- profile_interp_1m(btl(25, 12.3))
  expect_equal(nrow(r), 1L)
  expect_equal(r$depth_m, 25)
  expect_equal(r$value, 12.3)
  expect_true(r$at_sample)
  # off the grid, a lone bottle yields nothing
  expect_equal(nrow(profile_interp_1m(btl(25.5, 12.3))), 0L)
})

test_that("profile_interp_1m: duplicate depths are averaged", {
  r <- profile_interp_1m(btl(c(0, 10, 10, 20), c(10, 6, 8, 2)))
  expect_equal(r$value[r$depth_m == 10], 7)
  expect_equal(r$value[r$depth_m == 5], 8.5)
  expect_equal(sum(r$depth_m == 10), 1L)
})

test_that("profile_interp_1m: a NULL, flagged or non-finite value leaves only its own variable", {
  d <- rbind(
    btl(c(0, 50, 100), c(16, 12, 9), type = "temperature"),
    btl(c(0, 50, 100), c(6, NA, 4), type = "oxygen_ml_l"),
    btl(c(0, 50, 100), c(1, 2, 3), q = c(NA, "8.0", "9"), type = "nitrate"),
    btl(c(0, 50, 100), c(33, NaN, Inf), type = "salinity"))
  r <- profile_interp_1m(d)
  tp <- split(r, r$measurement_type)
  # temperature keeps its 50 m bottle
  expect_equal(tp$temperature$value[tp$temperature$depth_m == 25], 14)
  # oxygen brackets 0-100 m without the missing 50 m bottle
  expect_equal(tp$oxygen_ml_l$value[tp$oxygen_ml_l$depth_m == 50], 5)
  expect_equal(unique(tp$oxygen_ml_l$gap_m[!tp$oxygen_ml_l$at_sample]), 100)
  # nitrate: 8.0 and 9 dropped, one bottle left -> its depth only
  expect_equal(tp$nitrate$depth_m, 0)
  # salinity: NaN and Inf dropped
  expect_equal(tp$salinity$depth_m, 0)
  expect_setequal(names(tp), c("temperature", "oxygen_ml_l", "nitrate", "salinity"))
})

test_that("profile_interp_1m: casts are kept apart and ordered; no rows in, none out", {
  d <- rbind(btl(c(10, 0), c(1, 0), cast = "b"), btl(c(0, 2), c(0, 2), cast = "a"))
  r <- profile_interp_1m(d)
  expect_equal(r$cast_key, c(rep("a", 3), rep("b", 11)))
  expect_equal(r$value[r$cast_key == "b"], (0:10) / 10)
  e <- profile_interp_1m(btl(1, 1)[0, ])
  expect_equal(nrow(e), 0L)
  expect_named(e, c("cast_key", "measurement_type", "depth_m", "value", "gap_m", "at_sample"))
})

test_that("profile_interp_1m: step_m and other column names", {
  d <- data.frame(id = "x", z = c(0, 10), t = c(0, 10))
  r <- profile_interp_1m(d, group = "id", depth = "z", value = "t", qual = NULL, step_m = 5)
  expect_equal(r$depth_m, c(0, 5, 10))
  expect_equal(r$value, c(0, 5, 10))
})

test_that("profile_sampling: bottles, largest gap and depth range per cast x variable", {
  d <- rbind(
    btl(c(0, 10, 30, 75, 75), c(16, 15, 11, 9, 9)),
    btl(c(0, 10, 30, 75), c(6, NA, 5, 3), type = "oxygen_ml_l"),
    btl(40, 8, cast = "c2"))
  s <- profile_sampling(d)
  expect_named(s, c("cast_key", "measurement_type", "n_samples", "gap_max_m", "depth_min_m", "depth_max_m"))
  t1 <- s[s$cast_key == "c1" & s$measurement_type == "temperature", ]
  expect_equal(c(t1$n_samples, t1$gap_max_m, t1$depth_min_m, t1$depth_max_m), c(4, 45, 0, 75))
  o1 <- s[s$measurement_type == "oxygen_ml_l", ]
  expect_equal(c(o1$n_samples, o1$gap_max_m), c(3, 45))
  c2 <- s[s$cast_key == "c2", ]
  expect_equal(c2$n_samples, 1L)
  expect_true(is.na(c2$gap_max_m))
  expect_equal(c2$depth_min_m, 40)
})

test_that("profile_sampling: per-layer bottle counts and the largest gap overlapping each layer", {
  d <- btl(c(0, 10, 30, 75, 150, 250), c(16, 15, 11, 9, 8, 7))
  s <- profile_sampling(d, layers = list(l0_100 = c(0, 100), l0_200 = c(0, 200)))
  expect_equal(s$n_l0_100, 4L)
  expect_equal(s$n_l0_200, 5L)
  # 75-150 overlaps 0-100 (75 m); 150-250 overlaps 0-200 (100 m)
  expect_equal(s$gap_max_l0_100, 75)
  expect_equal(s$gap_max_l0_200, 100)
  # a layer the profile does not reach
  s2 <- profile_sampling(d, layers = list(deep = c(500, 600)))
  expect_equal(s2$n_deep, 0L)
  expect_true(is.na(s2$gap_max_deep))
})
