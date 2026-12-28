use std::collections::BTreeSet;
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub const TAP_POOL: u8 = 64;

pub const BOX_DISK_RESERVE_MIB: u32 = 8192;

pub const HOST_MEMORY_RESERVE_MIB: u64 = 4096;

pub const MAX_MEMORY_OVERSUBSCRIPTION_PERCENT: u64 = 100;

#[must_use]
pub fn reserve_mib(disk_mib: NonZeroU32) -> u64 {
    u64::from(disk_mib.get().min(BOX_DISK_RESERVE_MIB))
}

#[must_use]
pub fn restore_charge_mib(bytes: u64, disk_mib: NonZeroU32) -> u64 {
    (2 * bytes.div_ceil(1024 * 1024)).saturating_sub(reserve_mib(disk_mib))
}

#[derive(Clone, Debug, Default)]
pub struct Tally(Arc<AtomicU64>);

impl Tally {
    #[must_use]
    pub fn mib(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn charge(&self, mib: u64) -> Charge {
        self.0.fetch_add(mib, Ordering::SeqCst);
        Charge {
            staging: self.clone(),
            mib,
        }
    }
}

#[derive(Debug)]
pub struct Charge {
    staging: Tally,
    mib: u64,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.staging.0.fetch_sub(self.mib, Ordering::SeqCst);
    }
}

#[must_use]
pub fn headroom_mib(total_mib: u64) -> u64 {
    (total_mib / 4).max(HOST_MEMORY_RESERVE_MIB)
}

#[must_use]
pub fn memory_cap_mib(total_mib: u64) -> u64 {
    total_mib.saturating_sub(HOST_MEMORY_RESERVE_MIB)
}

#[must_use]
pub fn memory_budget_mib(total_mib: u64) -> u64 {
    total_mib.saturating_sub(headroom_mib(total_mib))
}

#[must_use]
pub fn oversubscribed_memory_budget_mib(budget_mib: u64, percent: u64) -> u64 {
    budget_mib.saturating_mul(100 + percent) / 100
}

fn boxes_for_budget(budget_mib: u64, box_memory_mib: NonZeroU32, max_devices: u8) -> NonZeroU32 {
    let boxes =
        u8::try_from(budget_mib / u64::from(box_memory_mib.get())).map_or(max_devices, |boxes| boxes.min(max_devices));
    NonZeroU32::MIN.saturating_add(u32::from(boxes.saturating_sub(1)))
}

#[must_use]
pub fn default_box_capacity(total_mib: u64, box_memory_mib: NonZeroU32) -> NonZeroU32 {
    boxes_for_budget(
        oversubscribed_memory_budget_mib(memory_budget_mib(total_mib), MAX_MEMORY_OVERSUBSCRIPTION_PERCENT),
        box_memory_mib,
        TAP_POOL,
    )
}

#[must_use]
pub fn mib(value: i64) -> Option<NonZeroU32> {
    u32::try_from(value).ok().and_then(NonZeroU32::new)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Held {
    pub drives: Vec<String>,
    pub suspended_drives: Vec<String>,
    pub disk_reserved_mib: u64,
    pub memory_budget_mib: u64,
    pub memory_held_mib: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Disk {
    pub total_mib: u64,
    pub free_mib: u64,
    pub written_mib: u64,
    pub suspended_mib: u64,
}

impl Disk {
    #[must_use]
    pub fn headroom_mib(&self) -> u64 {
        (self.total_mib / 10).max(8192)
    }

    #[must_use]
    #[expect(
        clippy::expect_used,
        clippy::missing_panics_doc,
        reason = "headroom is at least 8192 MiB, so with the 8192 MiB reserve the floor is at least 16384 MiB"
    )]
    pub fn floor_mib(&self) -> NonZeroU64 {
        NonZeroU64::new(self.headroom_mib() + u64::from(BOX_DISK_RESERVE_MIB))
            .expect("headroom is at least 8192 MiB, so the floor is at least 16384 MiB")
    }

    #[must_use]
    pub fn budget_mib(&self) -> u64 {
        (self.free_mib + self.written_mib).saturating_sub(self.headroom_mib())
    }

    #[must_use]
    pub fn short_mib(&self, held_mib: u64, staged_mib: u64, charge_mib: u64) -> u64 {
        (held_mib + staged_mib + charge_mib + self.headroom_mib()).saturating_sub(self.free_mib)
    }

    pub fn stages(&self, held_mib: u64, staged_mib: u64, charge_mib: u64) -> Result<(), String> {
        if self.short_mib(held_mib, staged_mib, charge_mib) == 0 {
            return Ok(());
        }
        Err(format!(
            "staging it needs {charge_mib} MiB of host disk beyond the box's reserve, but the host has {} MiB free, keeps {} MiB free, its boxes keep {held_mib} MiB to grow into and other restores hold {staged_mib} MiB; free disk on the host",
            self.free_mib,
            self.headroom_mib()
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Size {
    pub memory_mib: NonZeroU32,
    pub disk_mib: NonZeroU32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Tap {
    index: u8,
    size: Size,
}

impl Tap {
    #[must_use]
    pub fn index(&self) -> u8 {
        self.index
    }

    #[must_use]
    pub fn memory_mib(&self) -> NonZeroU32 {
        self.size.memory_mib
    }

    #[must_use]
    pub fn disk_mib(&self) -> NonZeroU32 {
        self.size.disk_mib
    }

    fn into_parts(self) -> (u8, Size) {
        (self.index, self.size)
    }

    #[must_use]
    pub fn device(&self) -> String {
        format!("tumpel{}", self.index)
    }

    #[must_use]
    pub fn gateway(&self) -> String {
        format!("172.16.{}.1", self.index)
    }

    #[must_use]
    pub fn guest(&self) -> String {
        format!("172.16.{}.2", self.index)
    }

    #[must_use]
    pub fn guest_mac(&self) -> String {
        format!("06:00:ac:10:{:02x}:02", self.index)
    }

    #[must_use]
    pub fn kernel_ip(&self) -> String {
        format!("ip={}::{}:255.255.255.252::eth0:off", self.guest(), self.gateway())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PoolExhausted {
    Devices {
        devices: u8,
    },
    Memory {
        boxes: usize,
        held_mib: u64,
        budget_mib: u64,
        requested_mib: NonZeroU32,
    },
    Disk {
        boxes: usize,
        held_mib: u64,
        disk: Disk,
        requested_mib: NonZeroU32,
    },
}

impl fmt::Display for PoolExhausted {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Devices { devices } => write!(
                formatter,
                "all {devices} TAP devices of this host are held by boxes"
            ),
            Self::Memory {
                boxes,
                held_mib,
                budget_mib,
                requested_mib,
            } => write!(
                formatter,
                "this host's {boxes} boxes hold {held_mib} MiB of the {budget_mib} MiB it gives boxes, so a box of {requested_mib} MiB does not fit"
            ),
            Self::Disk {
                boxes,
                held_mib,
                disk,
                requested_mib,
            } => write!(
                formatter,
                "this host has {} MiB of free disk and keeps {} MiB of it free; its {boxes} boxes keep {held_mib} MiB to grow into, so the {} MiB a box disk of {requested_mib} MiB keeps does not fit; free disk on the host",
                disk.free_mib,
                disk.floor_mib(),
                reserve_mib(*requested_mib)
            ),
        }
    }
}

pub struct TapPool {
    held: BTreeSet<u8>,
    devices: u8,
    budget_mib: u64,
    oversubscription_percent: u64,
    box_size: Size,
    held_mib: u64,
    reserved_disk: Tally,
    slice: Option<String>,
    outside_slice: BTreeSet<u8>,
}

impl TapPool {
    #[must_use]
    pub fn new(budget_mib: u64, box_size: Size) -> Self {
        Self {
            held: BTreeSet::new(),
            devices: TAP_POOL,
            budget_mib,
            oversubscription_percent: 0,
            box_size,
            held_mib: 0,
            reserved_disk: Tally::default(),
            slice: None,
            outside_slice: BTreeSet::new(),
        }
    }

    pub fn limit_devices(&mut self, box_capacity: NonZeroU32) {
        self.devices = u8::try_from(box_capacity.get()).map_or(TAP_POOL, |boxes| boxes.min(TAP_POOL));
    }

    #[must_use]
    pub fn size(&self, memory_mib: Option<NonZeroU32>, disk_mib: Option<NonZeroU32>) -> Size {
        let memory_mib = memory_mib.unwrap_or(self.box_size.memory_mib);
        Size {
            memory_mib: memory_mib.saturating_add(memory_mib.get() % 2),
            disk_mib: disk_mib.unwrap_or(self.box_size.disk_mib),
        }
    }

    #[must_use]
    pub fn disk_reserved_mib(&self) -> u64 {
        self.reserved_disk.mib()
    }

    #[must_use]
    pub fn reserves(&self) -> Tally {
        self.reserved_disk.clone()
    }

    #[must_use]
    pub fn budget_mib(&self) -> u64 {
        self.budget_mib
    }

    #[must_use]
    pub fn held_mib(&self) -> u64 {
        self.held_mib
    }

    fn admits(&self, size: Size, disk: Disk) -> Result<(), PoolExhausted> {
        if self.held.range(..self.devices).count() == usize::from(self.devices) {
            return Err(PoolExhausted::Devices { devices: self.devices });
        }
        let memory_mib = size.memory_mib;
        let reserves_memory = self.slice.is_none() || !self.outside_slice.is_empty();
        if reserves_memory && self.held_mib + u64::from(memory_mib.get()) > self.budget_mib {
            return Err(PoolExhausted::Memory {
                boxes: self.held.len(),
                held_mib: self.held_mib,
                budget_mib: self.budget_mib,
                requested_mib: memory_mib,
            });
        }
        if self.disk_reserved_mib() + reserve_mib(size.disk_mib) + disk.floor_mib().get() > disk.free_mib {
            return Err(PoolExhausted::Disk {
                boxes: self.held.len(),
                held_mib: self.disk_reserved_mib(),
                disk,
                requested_mib: size.disk_mib,
            });
        }
        Ok(())
    }

    pub fn claim(&mut self, size: Size, disk: Disk) -> Result<Tap, PoolExhausted> {
        self.admits(size, disk)?;
        let index = (0..self.devices)
            .find(|index| !self.held.contains(index))
            .ok_or(PoolExhausted::Devices { devices: self.devices })?;
        self.held.insert(index);
        self.hold(size);
        Ok(Tap { index, size })
    }

    pub fn claim_from_line(&mut self, size: Size, disk: Disk) -> Result<Tap, PoolExhausted> {
        let budget_mib = oversubscribed_memory_budget_mib(self.budget_mib, self.oversubscription_percent);
        if self.held_mib + u64::from(size.memory_mib.get()) > budget_mib {
            return Err(PoolExhausted::Memory {
                boxes: self.held.len(),
                held_mib: self.held_mib,
                budget_mib,
                requested_mib: size.memory_mib,
            });
        }
        self.claim(size, disk)
    }

    pub fn oversubscribe(&mut self, percent: i32) {
        self.oversubscription_percent = percent.unsigned_abs().into();
    }

    pub fn slice_caps_memory(&mut self, slice: String) {
        self.slice = Some(slice);
    }

    #[must_use]
    pub fn slice(&self) -> Option<&str> {
        self.slice.as_deref()
    }

    pub fn outside_slice(&mut self, tap: &Tap) {
        self.outside_slice.insert(tap.index);
    }

    pub fn claim_device(&mut self, index: i32, size: Size) -> Result<Tap, String> {
        let index = self.hold_device(index)?;
        self.hold(size);
        Ok(Tap { index, size })
    }

    pub fn hold_device(&mut self, index: i32) -> Result<u8, String> {
        u8::try_from(index)
            .ok()
            .filter(|index| self.held.insert(*index))
            .ok_or_else(|| format!("TAP device tumpel{index} is not a tumpel TAP device or is held by another box"))
    }

    fn hold(&mut self, size: Size) {
        self.held_mib += u64::from(size.memory_mib.get());
        self.reserved_disk
            .0
            .fetch_add(reserve_mib(size.disk_mib), Ordering::SeqCst);
    }

    pub fn release(&mut self, tap: Tap) {
        let (index, size) = tap.into_parts();
        self.held_mib -= u64::from(size.memory_mib.get());
        self.reserved_disk
            .0
            .fetch_sub(reserve_mib(size.disk_mib), Ordering::SeqCst);
        self.release_device(index);
    }

    pub fn release_device(&mut self, index: u8) {
        self.held.remove(&index);
        self.outside_slice.remove(&index);
    }

    #[must_use]
    pub fn capacity(&self) -> NonZeroU32 {
        let budget_mib = if self.slice.is_some() {
            oversubscribed_memory_budget_mib(self.budget_mib, MAX_MEMORY_OVERSUBSCRIPTION_PERCENT)
        } else {
            self.budget_mib
        };
        boxes_for_budget(budget_mib, self.size(None, None).memory_mib, self.devices)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::{
        default_box_capacity, headroom_mib, memory_budget_mib, memory_cap_mib, reserve_mib, Disk, PoolExhausted, Size,
        TapPool, TAP_POOL,
    };

    fn memory(memory_mib: u32) -> Size {
        Size {
            memory_mib: NonZeroU32::new(memory_mib).expect("a positive size"),
            disk_mib: BOX.disk_mib,
        }
    }

    const DEFAULT: NonZeroU32 = NonZeroU32::new(4096).expect("a positive size");

    const BOX: Size = Size {
        memory_mib: DEFAULT,
        disk_mib: NonZeroU32::new(32_768).expect("a positive size"),
    };

    const ROOMY: Disk = Disk {
        total_mib: 1 << 30,
        free_mib: 1 << 29,
        written_mib: 0,
        suspended_mib: 0,
    };

    #[test]
    fn a_44_gib_host_refuses_the_box_that_would_pass_its_budget_at_configured_size() {
        let budget = memory_budget_mib(45_056);
        assert_eq!(budget, 33_792);
        let mut pool = TapPool::new(budget, BOX);
        assert_eq!(pool.capacity().get(), 8);
        let taps: Vec<_> = (0..8)
            .map(|_| {
                pool.claim(pool.size(None, None), ROOMY)
                    .expect("a box at the configured 4 GiB")
            })
            .collect();
        assert_eq!(
            pool.claim(pool.size(None, None), ROOMY)
                .map_err(|refused| refused.to_string()),
            Err(
                "this host's 8 boxes hold 32768 MiB of the 33792 MiB it gives boxes, so a box of 4096 MiB does not fit"
                    .to_string()
            )
        );
        assert!(pool.claim(memory(1024), ROOMY).is_ok());
        assert_eq!(taps.len(), 8);
    }

    #[test]
    fn an_odd_memory_size_takes_the_next_even_one_for_a_box_and_for_the_capacity() {
        let pool = TapPool::new(8191, memory(4095));
        assert_eq!(pool.size(NonZeroU32::new(513), None), memory(514));
        assert_eq!(pool.size(NonZeroU32::new(65_535), None), memory(65_536));
        assert_eq!(pool.size(NonZeroU32::new(65_536), None), memory(65_536));
        assert_eq!(pool.size(None, None), memory(4096));
        assert_eq!(pool.capacity().get(), 1);
    }

    #[test]
    fn a_box_above_the_budget_is_admitted_while_the_slice_caps_memory_and_every_box_runs_in_it() {
        let mut pool = TapPool::new(8192, BOX);
        pool.slice_caps_memory("/user.slice/tumpel-boxes.slice".to_string());
        let taps: Vec<_> = (0..3).map(|_| pool.claim(BOX, ROOMY).expect("a 4 GiB box")).collect();
        assert_eq!(pool.held_mib(), 12_288);
        assert_eq!(taps.len(), 3);
    }

    #[test]
    fn the_budget_holds_while_the_slice_does_not_cap_memory() {
        let mut pool = TapPool::new(8192, BOX);
        let taps: Vec<_> = (0..2).map(|_| pool.claim(BOX, ROOMY).expect("a 4 GiB box")).collect();
        assert_eq!(
            pool.claim(BOX, ROOMY).map_err(|refused| refused.to_string()),
            Err(
                "this host's 2 boxes hold 8192 MiB of the 8192 MiB it gives boxes, so a box of 4096 MiB does not fit"
                    .to_string()
            )
        );
        assert_eq!(taps.len(), 2);
    }

    #[test]
    fn the_budget_holds_while_an_adopted_box_runs_outside_the_slice_and_lifts_when_it_releases() {
        let mut pool = TapPool::new(8192, BOX);
        pool.slice_caps_memory("/user.slice/tumpel-boxes.slice".to_string());
        let outside = pool.claim_device(5, BOX).expect("a handed box");
        pool.outside_slice(&outside);
        let inside = pool.claim(BOX, ROOMY).expect("a box within the budget");
        assert_eq!(
            pool.claim(BOX, ROOMY),
            Err(PoolExhausted::Memory {
                boxes: 2,
                held_mib: 8192,
                budget_mib: 8192,
                requested_mib: DEFAULT
            })
        );
        pool.release(outside);
        assert!(pool.claim(BOX, ROOMY).is_ok());
        assert!(pool.claim(BOX, ROOMY).is_ok());
        assert_eq!(pool.held_mib(), 12_288);
        assert_eq!(inside.device(), "tumpel0");
    }

    #[test]
    fn the_budget_is_total_memory_less_the_headroom_whatever_is_free() {
        assert_eq!(headroom_mib(59_392), 14_848);
        assert_eq!(memory_budget_mib(59_392), 44_544);
        assert_eq!(memory_budget_mib(8192), 4096);
        assert_eq!(memory_budget_mib(4096), 0);
    }

    #[test]
    fn the_cap_is_never_below_the_budget_and_equals_it_up_to_16_gib() {
        assert_eq!((memory_cap_mib(48_173), memory_budget_mib(48_173)), (44_077, 36_130));
        assert_eq!((memory_cap_mib(16_384), memory_budget_mib(16_384)), (12_288, 12_288));
        assert_eq!((memory_cap_mib(8192), memory_budget_mib(8192)), (4096, 4096));
    }

    #[test]
    fn a_handover_adopts_every_box_whatever_its_device_and_admits_new_ones_once_they_fit() {
        let mut pool = TapPool::new(8192, BOX);
        let handed: Vec<_> = [11, 70, 255]
            .into_iter()
            .map(|index| pool.claim_device(index, BOX).expect("a handed box"))
            .collect();
        assert_eq!(
            pool.claim(BOX, ROOMY),
            Err(PoolExhausted::Memory {
                boxes: 3,
                held_mib: 12_288,
                budget_mib: 8192,
                requested_mib: DEFAULT
            })
        );
        assert!(pool.claim_device(70, BOX).is_err());
        assert!(pool.claim_device(256, BOX).is_err());
        let mut handed = handed.into_iter();
        pool.release(handed.next().expect("tumpel11"));
        pool.release(handed.next().expect("tumpel70"));
        assert_eq!(
            pool.claim(BOX, ROOMY)
                .expect("a box fits beside one handed box")
                .device(),
            "tumpel0"
        );
    }

    #[test]
    fn boxes_are_admitted_while_their_memory_fits_the_budget_and_the_first_box_too() {
        let mut pool = TapPool::new(12_288, BOX);
        let first = pool.claim(BOX, ROOMY).expect("first default box");
        let second = pool.claim(memory(8192), ROOMY).expect("a box asking for 8 GiB");
        assert_eq!(
            pool.claim(memory(128), ROOMY),
            Err(PoolExhausted::Memory {
                boxes: 2,
                held_mib: 12_288,
                budget_mib: 12_288,
                requested_mib: NonZeroU32::new(128).expect("128")
            })
        );
        pool.release(second);
        pool.release(first);
        let mut small = TapPool::new(memory_budget_mib(8192), BOX);
        assert_eq!(
            small
                .claim(memory(65_536), ROOMY)
                .map_err(|refused| refused.to_string()),
            Err(
                "this host's 0 boxes hold 0 MiB of the 4096 MiB it gives boxes, so a box of 65536 MiB does not fit"
                    .to_string()
            )
        );
        assert!(small.claim(BOX, ROOMY).is_ok());
    }

    #[test]
    fn a_host_out_of_devices_says_so_and_a_freed_device_admits_the_next_box() {
        let mut pool = TapPool::new(1_048_576, BOX);
        let taps: Vec<_> = (0..64).map(|_| pool.claim(BOX, ROOMY).expect("a device")).collect();
        assert_eq!(pool.claim(BOX, ROOMY), Err(PoolExhausted::Devices { devices: 64 }));
        assert_eq!(
            PoolExhausted::Devices { devices: 64 }.to_string(),
            "all 64 TAP devices of this host are held by boxes"
        );
        assert_eq!(pool.capacity().get(), 64);
        let mut taps = taps.into_iter();
        pool.release(taps.next().expect("the first device"));
        assert_eq!(pool.claim(BOX, ROOMY).expect("the returned device").device(), "tumpel0");
    }

    #[test]
    fn claims_stay_below_the_configured_box_capacity() {
        let mut pool = TapPool::new(1_048_576, BOX);
        pool.limit_devices(NonZeroU32::new(2).expect("two boxes"));
        assert_eq!(pool.capacity().get(), 2);
        let first = pool.claim(BOX, ROOMY).expect("the first configured device");
        let second = pool.claim(BOX, ROOMY).expect("the second configured device");
        assert_eq!(
            (first.device(), second.device()),
            ("tumpel0".to_string(), "tumpel1".to_string())
        );
        assert_eq!(pool.claim(BOX, ROOMY), Err(PoolExhausted::Devices { devices: 2 }));
        pool.release(second);
        assert_eq!(pool.claim(BOX, ROOMY).expect("the returned device").device(), "tumpel1");
    }

    #[test]
    fn default_box_capacity_scales_with_oversubscribed_memory_and_caps_at_tap_pool() {
        let two_gib = NonZeroU32::new(2048).expect("2048");
        let four_gib = NonZeroU32::new(4096).expect("4096");
        assert_eq!(default_box_capacity(44_032, two_gib).get(), 32);
        assert_eq!(default_box_capacity(44_032, four_gib).get(), 16);
        assert_eq!(default_box_capacity(8192, two_gib).get(), 4);
        assert_eq!(default_box_capacity(4096, two_gib).get(), 1);
        assert_eq!(default_box_capacity(131_072, two_gib).get(), u32::from(TAP_POOL));
    }

    #[test]
    fn slice_capped_pool_reports_oversubscribed_capacity_within_its_device_limit() {
        let two_gib = memory(2048);
        let budget = memory_budget_mib(44_032);
        let mut pool = TapPool::new(budget, two_gib);
        pool.limit_devices(default_box_capacity(44_032, two_gib.memory_mib));
        assert_eq!(pool.capacity().get(), 16);
        pool.slice_caps_memory("/user.slice/tumpel-boxes.slice".to_string());
        assert_eq!(pool.capacity().get(), 32);
        let taps: Vec<_> = (0..20)
            .map(|_| pool.claim(two_gib, ROOMY).expect("a 2 GiB box"))
            .collect();
        assert_eq!(taps.len(), 20);

        let mut capped = TapPool::new(budget, two_gib);
        capped.limit_devices(NonZeroU32::new(8).expect("eight boxes"));
        capped.slice_caps_memory("/user.slice/tumpel-boxes.slice".to_string());
        assert_eq!(capped.capacity().get(), 8);
        let held: Vec<_> = (0..8)
            .map(|_| capped.claim(two_gib, ROOMY).expect("a capped box"))
            .collect();
        assert_eq!(held.len(), 8);
        assert_eq!(capped.claim(two_gib, ROOMY), Err(PoolExhausted::Devices { devices: 8 }));
    }

    #[test]
    fn a_reattached_box_is_charged_the_memory_it_booted_with() {
        let mut pool = TapPool::new(12_288, BOX);
        let handed = pool.claim_device(5, memory(8192)).expect("device 5");
        assert_eq!(handed.device(), "tumpel5");
        assert!(pool.claim_device(5, BOX).is_err());
        assert!(pool.claim(memory(8192), ROOMY).is_err());
        pool.release(handed);
        assert!(pool.claim(memory(8192), ROOMY).is_ok());
    }

    #[test]
    fn box_disks_are_admitted_by_what_they_wrote_and_a_reserve_not_by_their_full_size() {
        let mut pool = TapPool::new(1_048_576, BOX);
        let sparse = Disk {
            total_mib: 395_700,
            free_mib: 344_398,
            written_mib: 9059,
            suspended_mib: 0,
        };
        assert_eq!(sparse.budget_mib(), 313_887);
        let taps: Vec<_> = (0..10)
            .map(|_| pool.claim(BOX, sparse).expect("a sparse box disk"))
            .collect();
        assert_eq!(pool.disk_reserved_mib(), 81_920);
        let full = Disk {
            total_mib: 395_700,
            free_mib: 129_682,
            written_mib: 230_000,
            suspended_mib: 0,
        };
        assert_eq!(
            pool.claim(BOX, full),
            Err(PoolExhausted::Disk {
                boxes: 10,
                held_mib: 81_920,
                disk: full,
                requested_mib: BOX.disk_mib
            })
        );
        assert_eq!(
            pool.claim(BOX, full).map_err(|refused| refused.to_string()),
            Err("this host has 129682 MiB of free disk and keeps 47762 MiB of it free; its 10 boxes keep 81920 MiB to grow into, so the 8192 MiB a box disk of 32768 MiB keeps does not fit; free disk on the host".to_string())
        );
        let mut taps = taps.into_iter();
        pool.release(taps.next().expect("the first box"));
        assert_eq!(pool.disk_reserved_mib(), 73_728);
        assert!(pool.claim(BOX, full).is_ok());
        assert_eq!(
            reserve_mib(NonZeroU32::new(4096).expect("4096")),
            4096,
            "a box disk smaller than the reserve keeps only its own size"
        );
    }

    #[test]
    fn an_empty_host_refuses_a_box_whose_reserve_would_leave_less_than_the_floor() {
        let small = Disk {
            total_mib: 40_000,
            free_mib: 24_575,
            written_mib: 0,
            suspended_mib: 0,
        };
        assert_eq!((small.headroom_mib(), small.floor_mib().get()), (8192, 16_384));
        let mut pool = TapPool::new(1_048_576, BOX);
        assert_eq!(
            pool.claim(BOX, small),
            Err(PoolExhausted::Disk {
                boxes: 0,
                held_mib: 0,
                disk: small,
                requested_mib: BOX.disk_mib
            })
        );
        let fits = Disk {
            free_mib: 24_576,
            ..small
        };
        let only = pool.claim(BOX, fits).expect("a box that leaves the floor free");
        assert_eq!(only.disk_mib(), BOX.disk_mib);
        assert!(matches!(
            pool.claim(BOX, fits),
            Err(PoolExhausted::Disk { boxes: 1, .. })
        ));
        let large = Disk {
            total_mib: 395_700,
            free_mib: 0,
            written_mib: 0,
            suspended_mib: 0,
        };
        assert_eq!((large.headroom_mib(), large.floor_mib().get()), (39_570, 47_762));
    }

    #[test]
    fn each_device_carries_its_own_slash_30() {
        let mut pool = TapPool::new(1_048_576, BOX);
        let taps: Vec<_> = (0..12).map(|_| pool.claim(BOX, ROOMY).expect("tap")).collect();
        let last = &taps[11];
        assert_eq!(last.device(), "tumpel11");
        assert_eq!(last.gateway(), "172.16.11.1");
        assert_eq!(last.guest_mac(), "06:00:ac:10:0b:02");
        assert_eq!(
            last.kernel_ip(),
            "ip=172.16.11.2::172.16.11.1:255.255.255.252::eth0:off"
        );
    }
}
