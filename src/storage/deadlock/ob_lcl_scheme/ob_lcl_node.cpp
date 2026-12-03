/*
 * Copyright (c) 2025 OceanBase.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <algorithm>
#include "lib/time/ob_clock_generator.h"
#include "rust/config.h"
#include "ob_lcl_node.h"
#include "share/rc/ob_server_runtime.h"
#include "storage/deadlock/ob_deadlock_detector_mgr.h"
#include "storage/deadlock/ob_deadlock_inner_table_service.h"

namespace oceanbase
{
namespace share
{
namespace detector
{

using namespace common;

TLOCAL(bool, Holding_lock::holding_lock_) = false;

static constexpr int64_t PARENT_CHILD_CHECK_INTERVAL = 10_s;

ObLCLNode::ObLCLNode(const UserBinaryKey &user_key,
                     const uint64_t resource_id,
                     const DetectCallBack &on_detect_operation,
                     const CollectCallBack &on_collect_operation,
                     const ObDetectorPriority &priority,
                     const uint64_t start_delay,
                     const uint32_t count_down_allow_detect,
                     const bool auto_activate_when_detected,
                     DetectorKind kind)
  : self_key_(user_key),
  timeout_ts_(0),
  lclv_(0),
  private_label_(resource_id, priority),
  public_label_(private_label_),
  detect_callback_(on_detect_operation),
  collect_callback_(on_collect_operation),
  auto_activate_when_detected_(auto_activate_when_detected),
  is_synthetic_parent_(kind == DetectorKind::SYNTHETIC_PARENT),
  next_scan_ts_(INT64_MAX),
  retired_(false),
  period_start_ts_(0),
  phase_width_us_(0),
  reported_waiting_(false),
  sent_cycle_info_(false),
  count_down_allow_detect_(count_down_allow_detect),
  lock_(ObLatchIds::DEADLOCK_LOCK)
{
  #define PRINT_WRAPPER K(*this), K(resource_id), K(on_detect_operation),\
                        K(priority), K(auto_activate_when_detected)
  successfully_constructed_ = detect_callback_.is_valid() &&
                              on_collect_operation.is_valid();
  created_time_ = ObClockGenerator::getRealClock();
  allow_detect_time_ = created_time_ + std::min<uint64_t>(start_delay, INT64_MAX - created_time_);
  next_child_check_ts_ = created_time_ + PARENT_CHILD_CHECK_INTERVAL;
  DETECT_LOG_(TRACE, "new detector instance created", PRINT_WRAPPER);
  #undef PRINT_WRAPPER
  ATOMIC_INC(&(ObIDeadLockDetector::total_constructed_count));
}

ObLCLNode::~ObLCLNode()
{
  ATOMIC_INC(&(ObIDeadLockDetector::total_destructed_count));
}

const ObDetectorPriority &ObLCLNode::get_priority() const
{
  return private_label_.get_priority();
}

int ObLCLNode::add_parent(const ObDependencyResource &parent)
{
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  LockGuard lock_guard(lock_);
  for (int64_t idx = 0; idx < parent_list_.count() && OB_SUCC(ret); ++idx) {
    if (parent == parent_list_.at(idx)) {
      ret = OB_ENTRY_EXIST;
    }
  }
  if (OB_SUCC(ret)) {
    if (OB_FAIL(parent_list_.push_back(parent))) {
      DETECT_LOG_(WARN, "push parent to patent list failed", K(*this), K(parent));
    } else {
      DETECT_LOG_(INFO, "push parent to patent list success", K(*this));
    }
  }

  return ret;
}

bool ObLCLNode::has_parent(const UserBinaryKey &parent_key) const
{
  LockGuard guard(lock_);
  if (!is_retired_()) {
    for (int64_t i = 0; i < parent_list_.count(); ++i) {
      if (parent_list_.at(i).get_user_key() == parent_key) {
        return true;
      }
    }
  }
  return false;
}

void ObLCLNode::set_timeout(const uint64_t timeout)
{
  LockGuard lock_guard(lock_);
  timeout_ts_ = ObClockGenerator::getRealClock() + timeout;
}

// Scans share wall-clock boundaries even when nodes register at different times.
static int64_t next_scan_time(int64_t now, int64_t allow_detect_time, int64_t interval)
{
  constexpr int64_t precision = 10_ms;
  constexpr int64_t reserve = 1_ms;
  const int64_t baseline = std::max(now, allow_detect_time);
  if (interval <= 0 || baseline > INT64_MAX - std::max(interval, reserve) - precision) {
    return INT64_MAX;
  }

  const int64_t next_round = baseline - baseline % interval + interval;
  const int64_t earliest = std::max(next_round, now + reserve);
  return (earliest + precision - 1) / precision * precision;
}

// A long, aligned scan interval still needs a scan in each of the two LCL phases.
static int32_t lcl_phase_width_us(int64_t interval)
{
  return static_cast<int32_t>(std::max(MIN_PHASE_WIDTH_US, interval));
}

int64_t ObLCLNode::schedule_first_scan(int64_t interval)
{
  next_scan_ts_ = next_scan_time(ObClockGenerator::getRealClock(), allow_detect_time_, interval);
  return next_scan_ts_;
}

void ObLCLNode::dec_count_down_allow_detect()
{
  uint32_t cnt = 0;
  bool cas_failed = false;
  do {
    cnt = ATOMIC_LOAD(&count_down_allow_detect_);
    if (cnt > 0) {
      cas_failed = (ATOMIC_CAS(&count_down_allow_detect_, cnt, cnt - 1) != cnt);
    }
  } while (cnt > 0 && cas_failed);
}

int ObLCLNode::add_resource_to_list_(const ObDependencyResource &resource,
                                     BlockList &block_list)
{
  int ret = OB_SUCCESS;
  int64_t i = 0;

  DETECT_TIME_GUARD(100_ms);
  for (; i < block_list.count(); ++i) {
    if (block_list.at(i).get_user_key() == resource.get_user_key()) {
      break;
    }
  }
  CLICK();
  if (i != block_list.count()) {
    ret = OB_ENTRY_EXIST;
  } else if (OB_FAIL(block_list.push_back(resource))) {
    DETECT_LOG_(WARN, "block_list_ push resource failed", K(resource));
  }

  return ret;
}

int ObLCLNode::block(const ObDependencyResource &resource)
{
  DETECT_TIME_GUARD(100_ms);
  LockGuard lock_guard(lock_);
  CLICK();
  return block_(resource);
}

int ObLCLNode::block_(const ObDependencyResource &resource)
{
  #define PRINT_WRAPPER KR(ret), K(block_list_), K(*this)
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  if (false == resource.is_valid()) {
    ret = OB_INVALID_ARGUMENT;
    DETECT_LOG_(WARN, "args invalid", PRINT_WRAPPER);
  } else {
    if (OB_FAIL(add_resource_to_list_(resource, block_list_))) {
      DETECT_LOG_(WARN, "block_list_ push resource failed", PRINT_WRAPPER);
    } else {
      DETECT_LOG_(TRACE, "block resource success", PRINT_WRAPPER);
    }
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::block(const BlockCallBack &func)
{
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  LockGuard lock_guard(lock_);
  if (CLICK() && !func.is_valid()) {
    ret = OB_ERR_UNEXPECTED;
    DETECT_LOG_(WARN, "func is invalid, probablly no memory", K(func), K(*this));
  } else if (CLICK() && OB_FAIL(block_callback_list_.push_back(func))) {
    DETECT_LOG_(WARN, "block_callback_list_ push func failed", K(func), K(*this));
  } else if (CLICK() &&
             OB_UNLIKELY(!block_callback_list_.at(block_callback_list_.count() - 1).is_valid())) {
    ret = OB_ERR_UNEXPECTED;
    DETECT_LOG_(ERROR, "copy block callback failed, push a invalid callback to list",
                       K(func), K(*this));
    block_callback_list_.pop_back();
  } else {
    DETECT_LOG_(TRACE, "block callback success", K(*this));
  }

  return ret;
}

int ObLCLNode::activate(const ObDependencyResource &resource)
{
  LockGuard lock_guard(lock_);
  return activate_(resource);
}

int ObLCLNode::activate_(const ObDependencyResource &resource)
{
  #define PRINT_WRAPPER KR(ret), K(resource), K(*this)
  int ret = OB_SUCCESS;
  int64_t idx = 0;
  
  DETECT_TIME_GUARD(100_ms);
  for (; idx < block_list_.count(); ++idx) {
    if (block_list_.at(idx) == resource) {
      break;
    }
  }
  CLICK();
  if (idx == block_list_.count()) {
    ret = OB_ENTRY_NOT_EXIST;
    DETECT_LOG_(WARN, "connot get resource index", PRINT_WRAPPER);
  } else if (OB_FAIL(block_list_.remove(idx))) {
    DETECT_LOG_(WARN, "block_list_ remove resource failed", PRINT_WRAPPER, K(idx));
  } else {
    DETECT_LOG_(INFO, "activate resource success", PRINT_WRAPPER);
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::activate_all()
{
  #define PRINT_WRAPPER KR(ret), K(*this)
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  LockGuard lock_guard(lock_);
  block_list_.reset();
  block_callback_list_.reset();

  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::get_block_list(common::ObIArray<ObDependencyResource> &cur_list) const
{
  #define PRINT_WRAPPER KR(ret), K(*this)
  int ret = OB_SUCCESS;
  DETECT_TIME_GUARD(100_ms);
  LockGuard lock_guard(lock_);
  if (OB_FAIL(cur_list.assign(block_list_))) {
    DETECT_LOG_(WARN, "fail to get block list", PRINT_WRAPPER);
  }
  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::replace_block_list(const ObIArray<ObDependencyResource> &new_list)
{
  #define PRINT_WRAPPER KR(ret), K(*this), K(new_list)
  int ret = OB_SUCCESS;
  bool need_replace = false;

  DETECT_TIME_GUARD(100_ms);
  {
    CLICK();
    LockGuard lock_guard(lock_);
    if (new_list.count() != block_list_.count()) {
      need_replace = true;
    } else {
      for (int64_t idx1 = 0; idx1 < new_list.count(); ++idx1) {
        bool resource_exist = false;
        for (int64_t idx2 = 0; idx2 < block_list_.count(); ++idx2) {
          if (new_list.at(idx1) == block_list_.at(idx2)) {
            resource_exist = true;
          } else if (new_list.at(idx1) == ObDependencyResource(self_key_)) {
            resource_exist = true;
            DETECT_LOG_(ERROR, "replace block list to block myself, should not happen", PRINT_WRAPPER);
          }
        }
        if (!resource_exist) {
          need_replace = true;
          break;
        }
      }
    }
    CLICK();
    if (need_replace) {
      if (OB_FAIL(block_list_.assign(new_list))) {
        DETECT_LOG_(WARN, "error occured while assgning list", PRINT_WRAPPER);
      } else {
        DETECT_LOG_(INFO, "block list is replaced", PRINT_WRAPPER);
      }
    }
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::get_resource_from_callback_list_(BlockList &blocklist_snapshot,
                                                ObIArray<bool> &remove_idxs)
{
  int ret = OB_SUCCESS;
  ObSEArray<ObDependencyResource, 5> resource_array;
  bool need_remove_call_back_flag = false;

  DETECT_TIME_GUARD(100_ms);
  for (int64_t idx = 0; idx < block_callback_list_.count(); ++idx) {
    need_remove_call_back_flag = false;
    resource_array.reset();
    BlockCallBack &call_back = block_callback_list_.at(idx);
    if (!call_back.is_valid()) {
      ret = OB_ERR_UNEXPECTED;
      DETECT_LOG_(ERROR, "callback is invalid, which should not happen",
                         KR(ret), K(*this), K(call_back));
    } else if (CLICK() && OB_FAIL(call_back(resource_array, need_remove_call_back_flag))) {
      DETECT_LOG_(WARN, "execute user callback failed", KR(ret), K(*this));
    } else {
      if (resource_array.empty()) {
        ret = OB_ERR_UNEXPECTED;
        DETECT_LOG_(WARN, "user callback return success, but resource array is empty",
                          KR(ret), K(*this));
      } else {
        for (int64_t idx = 0; idx < resource_array.count() && OB_SUCC(ret); ++idx) {
          if (!resource_array[idx].is_valid()) {
            ret = OB_ERR_UNEXPECTED;
            DETECT_LOG_(WARN, "get invalid resource", KR(ret), K(*this));
          } else if (resource_array[idx] == ObDependencyResource(self_key_)) {
            ret = OB_ERR_UNEXPECTED;
            DETECT_LOG_(WARN, "result of callback shows block myself, should not happen",
                              KR(ret), K(resource_array[idx]), K(*this));
          } else if (OB_FAIL(blocklist_snapshot.push_back(resource_array[idx]))) {
            DETECT_LOG_(WARN, "blocklist_snapshot push resource failed", KR(ret), K(*this));
            return ret;
          }
        }
      }
    }
    if (CLICK() && OB_FAIL(remove_idxs.push_back(need_remove_call_back_flag))) {// push falg anyway
      DETECT_LOG_(WARN, "remove_flag_list push flag failed", KR(ret), K(*this));
      return ret;
    } else {}
  }
  ret = OB_SUCCESS;
  return ret;
}

int ObLCLNode::remove_unuseful_callback_(ObIArray<bool> &remove_idxs)
{
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  if (false == remove_idxs.empty()) {
    if (remove_idxs.count() == block_callback_list_.count()) {
      CLICK();
      CallBackList new_call_back_list;
      for (int64_t idx = 0; idx < remove_idxs.count() && OB_SUCC(ret); ++idx) {
        if (false == remove_idxs.at(idx)) {
          if (OB_FAIL(new_call_back_list.push_back(block_callback_list_.at(idx)))) {
            DETECT_LOG_(WARN, "push resource to new callback list failed", KR(ret), K(*this));
          } else if (OB_UNLIKELY(!new_call_back_list[new_call_back_list.count() - 1].is_valid())) {
            DETECT_LOG_(WARN, "push callback to new list meet invalid callabck",
                              KR(ret), K(*this), K(idx), K(new_call_back_list),
                              K(block_callback_list_.at(idx)));
          }
        }
      }
      CLICK();
      if (OB_SUCC(ret)) {
        if (OB_FAIL(block_callback_list_.assign(new_call_back_list))) {
          DETECT_LOG_(WARN, "swap old and new callback list failed", KR(ret), K(*this));
        }
      }
    } else {
      DETECT_LOG_(WARN, "can not remove unuseful callback, cause array size not match",
                        KR(ret), K(*this));
    }
  } else {}
  return ret;
}

int ObLCLNode::get_state_snapshot_(BlockList &blocklist_snapshot,
                                  int64_t &lclv_snapshot,
                                  ObLCLLabel &public_label_snapshot)
{
  if (is_retired_()) {
    return OB_CANCELED;
  }
  int ret = OB_SUCCESS;
  ObSEArray<bool, COMMON_BLOCK_SIZE> remove_idxs;

  DETECT_TIME_GUARD(100_ms);
  if (CLICK() && OB_FAIL(blocklist_snapshot.assign(block_list_))) {
    DETECT_LOG_(WARN, "get block list copy failed", KR(ret), K(*this));
  } else if (CLICK() && OB_FAIL(get_resource_from_callback_list_(blocklist_snapshot, remove_idxs))) {
    DETECT_LOG_(WARN, "get resource from callback list failed", KR(ret), K(*this));
  } else if (CLICK() && OB_FAIL(remove_unuseful_callback_(remove_idxs))) {
    DETECT_LOG_(WARN, "could not remove unuseful callbacks", KR(ret), K(*this));
  } else {
    lclv_snapshot = lclv_;
    public_label_snapshot = public_label_;
  }
  return ret;
}

int ObLCLNode::broadcast_(const BlockList &list,
                          int64_t lclv,
                          const ObLCLLabel &public_label,
                          int64_t send_ts, int32_t phase_width_us) {
  int ret = OB_SUCCESS;
  DETECT_TIME_GUARD(100_ms);
  for (int64_t idx = 0; idx < list.count() && OB_SUCC(ret) && !is_retired_(); ++idx) {
    if (OB_FAIL(::oceanbase::share::server_service<::oceanbase::share::detector::ObDeadLockDetectorMgr>()->post_lcl_state_(
            list.at(idx).get_user_key(),
            lclv,
            public_label,
            send_ts, phase_width_us))) {
      DETECT_LOG_(WARN, "enqueue local lcl state failed",
                  KR(ret), K(list.at(idx)), K(lclv), K(public_label), K(*this));
    }
  }
  
  return ret;
}

int ObLCLNode::process_lcl_state(const int64_t lclv,
                                 const ObLCLLabel &label,
                                 const int64_t send_ts, int32_t send_phase_width_us)
{
  #define PRINT_WRAPPER KR(ret), K(*this), K(lclv), K(label), K(send_ts)
  int ret = OB_SUCCESS;
  bool detected_flag = false;
  bool forward_state = false;
  int64_t lclv_snapshot = INVALID_VALUE;
  ObLCLLabel public_label_snapshot;
  BlockList blocklist_snapshot;

  DETECT_TIME_GUARD(100_ms);
  const int64_t interval = config::_lcl_op_interval();
  const int32_t phase_width = lcl_phase_width_us(interval);
  const int64_t current_ts = ObClockGenerator::getRealClock();
  if (interval == 0 || !refresh_lcl_period_(current_ts, phase_width) || send_phase_width_us != phase_width) {
    return OB_SUCCESS;
  }
  CLICK();
  const int64_t current_phase = current_ts / phase_width;
  if (current_phase != send_ts / phase_width) {
    int64_t diff = current_ts - send_ts;
    if (diff > phase_width / 3) {
      DETECT_LOG_(WARN, "phase not match", K(diff), K(current_ts), K(*this));
    }
  } else {
    {
      CLICK();
      LockGuard guard(lock_);
      CLICK();
      if (current_phase % 2 == 0) {// LCLP
        process_lclp_state_(lclv);
      } else {// LCLS
        bool state_changed = false;
        if (CLICK() && OB_SUCCESS == process_lcls_state_(lclv, label, detected_flag, state_changed)
            && state_changed && current_ts >= allow_detect_time_
            && ATOMIC_LOAD(&count_down_allow_detect_) == 0) {
          ret = get_state_snapshot_(blocklist_snapshot, lclv_snapshot, public_label_snapshot);
          forward_state = ret == OB_SUCCESS;
        }
      }
    }
    if (detected_flag && !is_retired_()) {
      CLICK();
      ObDeadLockCycleInfo cycle_info;
      cycle_info.set_dest_key(self_key_);
      const int cycle_ret = share::server_service<ObDeadLockDetectorMgr>()->post_cycle_info_(cycle_info);
      if (cycle_ret != OB_SUCCESS) {
        ret = cycle_ret;
        DETECT_LOG_(WARN, "enqueue initial deadlock cycle info failed",
                    KR(ret), K(cycle_info), K(*this));
      }
    }
    if (forward_state && OB_SUCC(ret)) {
      // Forward the original timestamp so later hops can reject a previous phase.
      ret = broadcast_(blocklist_snapshot, lclv_snapshot, public_label_snapshot, send_ts, send_phase_width_us);
    }
  }

  return ret == OB_CANCELED ? OB_SUCCESS : ret;
  #undef PRINT_WRAPPER
}

void ObLCLNode::process_lclp_state_(const int64_t lclv)
{
  DETECT_TIME_GUARD(100_ms);
  if (lclv + 1 > lclv_) {
    lclv_ = lclv + 1;
  }
}

int ObLCLNode::process_lcls_state_(const int64_t lclv,
                                   const ObLCLLabel &label,
                                   bool &detected_flag, bool &state_changed)
{
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  state_changed = false;
  if (lclv >= lclv_) {
    state_changed = lclv > lclv_;
    lclv_ = lclv;
    if (label == private_label_) {
      if (sent_cycle_info_) {
        ret = OB_EAGAIN;
        if (REACH_TIME_INTERVAL(phase_width_us_)) {
          DETECT_LOG_(INFO, "cycle info has been sent in this period, giving up this time",
                            K(lclv), K(label), K(*this));
        }
      } else {
        DETECT_LOG_(INFO, "detect cycle", K(lclv), K(label), K(*this));
        sent_cycle_info_ = true;
        detected_flag = true;
      }
    } else if (label < public_label_) {
      public_label_ = label;
      state_changed = true;
    }
  }
  return ret;
}

int ObLCLNode::process_cycle_info(const ObDeadLockCycleInfo &cycle_info)
{
  if (is_retired_()) {
    return OB_SUCCESS;
  }
  CHECK_ARGS(cycle_info);
  #define PRINT_WRAPPER KR(ret), K(*this), K(cycle_info_copy)
  int ret = OB_SUCCESS;
  uint64_t event_id = 0;

  ObDeadLockCycleInfo cycle_info_copy;
  if (OB_FAIL(cycle_info_copy.assign(cycle_info))) {
    DETECT_LOG_(WARN, "fail to copy cycle info", PRINT_WRAPPER);
  } else {
    const ObArray<ObDetectorInnerReportInfo> &collected_info = cycle_info_copy.get_collected_info();
    if (!collected_info.empty()) {
      int64_t detector_id = private_label_.get_id();
      const UserBinaryKey &victim = collected_info[0].get_user_key(); 
      DETECT_LOG_(INFO, "witness deadlock", KP(this), K(detector_id), K_(self_key), K(victim));
    }
    DETECT_TIME_GUARD(100_ms);
    DETECT_LOG_(INFO, "receive deadlock cycle info", K(collected_info.count()), PRINT_WRAPPER);
    if (CLICK() && OB_SUCC(check_and_process_complete_cycle_(collected_info))) {
      DETECT_LOG_(INFO, "cycle collection done", PRINT_WRAPPER);
      CLICK();
      (void) ObDeadLockInnerTableService::insert_all(collected_info);
    } else if (is_retired_()) {
      return OB_SUCCESS;
    } else if (CLICK() && check_dead_loop_with_lock_(collected_info)) {
      DETECT_LOG_(INFO, "cycle info looped, drop it", PRINT_WRAPPER);
    } else if (CLICK() && OB_FAIL(generate_event_id_with_lock_(collected_info, event_id))) {
      DETECT_LOG_(WARN, "generate event id failed", PRINT_WRAPPER);
    } else if (CLICK() && OB_FAIL(append_report_info_(cycle_info_copy, event_id))) {
      DETECT_LOG_(WARN, "append report info to cycle info failed", PRINT_WRAPPER);
    } else if (CLICK() && OB_FAIL(broadcast_cycle_info_(cycle_info_copy))) {
      DETECT_LOG_(WARN, "keep broadcasting cycle info failed", PRINT_WRAPPER);
    } else {
      DETECT_LOG_(INFO, "successfully keep broadcasting cycle info", PRINT_WRAPPER);
    }
  }

  return ret;
  #undef PRINT_WRAPPER
}

int ObLCLNode::check_and_process_complete_cycle_(
               const ObIArray<ObDetectorInnerReportInfo> &collected_info)
{
  int ret = OB_SUCCESS;

  DETECT_TIME_GUARD(100_ms);
  if (!collected_info.empty() &&
      collected_info.at(0).get_detector_id() == private_label_.get_id()) {
    if (CLICK() && !if_self_has_lowest_priority_(collected_info)) {
      DETECT_LOG_(WARN, "killed node do not have the lowest priority in this cycle",
                       K(collected_info.count()), K(collected_info), K(*this));
    } else {
      CLICK();
      LockGuard guard(lock_);
      if (is_retired_()) {
        return OB_CANCELED;
      }
      if (CLICK() && OB_FAIL(detect_callback_(collected_info, 0))) {
        DETECT_LOG(WARN, "execute user call back failed", K(*this));
      } else {
        CLICK();
        DETECT_LOG(INFO, "deadlock detected",
                         K(collected_info.count()), K(collected_info), K(*this));
        if (auto_activate_when_detected_) {
          int64_t next_idx = 1;
          if (collected_info.count() == next_idx) {
            next_idx = 0;
          }
          ObDependencyResource peer_resource(collected_info.at(next_idx).get_user_key());
          int64_t peer_resource_idx = -1;
          for (int64_t idx = 0; idx < block_list_.count(); ++idx) {
            if (peer_resource == block_list_.at(idx)) {
              peer_resource_idx = idx;
              break;
            }
          }
          if (peer_resource_idx != -1) {
            block_list_.remove(peer_resource_idx);
          }
        }
      }
    }
    ret = OB_SUCCESS;
  } else {
    ret = OB_EAGAIN;
  }

  return ret;
}

bool ObLCLNode::if_self_has_lowest_priority_(
                const ObIArray<ObDetectorInnerReportInfo> &collected_info)
{
  DETECT_TIME_GUARD(100_ms);
  ObDetectorPriority lowest_priority(PRIORITY_RANGE::EXTREMELY_HIGH, UINT64_MAX);
  int64_t lowest_priority_idx = -1;
  for (int64_t i = 0; i < collected_info.count(); ++i) {
    if (collected_info.at(i).get_priority() < lowest_priority) {
      lowest_priority_idx = i;
      lowest_priority = collected_info.at(i).get_priority();
    }
  }
  return lowest_priority_idx == 0;
}

int ObLCLNode::generate_event_id_with_lock_(const ObIArray<ObDetectorInnerReportInfo>
                                                   &collected_info,
                                             uint64_t &event_id)
{
  DETECT_TIME_GUARD(100_ms);
  event_id = 0;
  LockGuard guard(lock_);
  if (collected_info.empty()) {
    uint64_t id = private_label_.get_id();
    event_id = murmurhash(&id, sizeof(id), event_id);
    int64_t create_time = created_time_;
    event_id = murmurhash(&create_time, sizeof(create_time), event_id);
  } else {
    event_id = collected_info.at(0).get_event_id();
  }
  return OB_SUCCESS;
}

bool ObLCLNode::check_dead_loop_with_lock_(const ObIArray<ObDetectorInnerReportInfo> &collected_info)
{
  int ret = OB_SUCCESS;
  int64_t idx = 0;

  DETECT_TIME_GUARD(100_ms);
  LockGuard guard(lock_);
  for (; idx < collected_info.count() && OB_SUCC(ret); ++idx) {
    if (collected_info.at(idx).get_user_key() == self_key_ &&
        collected_info.at(idx).get_detector_id() == private_label_.get_id()) {
      DETECT_LOG_(INFO, "dead loop occured", K(collected_info), K(*this));
      break;
    }
  }
  return idx != collected_info.count();
}

int ObLCLNode::append_report_info_(ObDeadLockCycleInfo &cycle_info,
                                   const uint64_t event_id)
{
  if (is_retired_()) {
    return OB_SUCCESS;
  }
  int ret = OB_SUCCESS;
  ObDetectorInnerReportInfo inner_report_info;
  ObDetectorUserReportInfo user_report_info;

  DETECT_TIME_GUARD(100_ms);
  if (CLICK() && OB_FAIL(collect_callback_(user_report_info))) {
    DETECT_LOG_(WARN, "execute collect callback failed", K(*this));
  } else if (CLICK() && OB_UNLIKELY(false == user_report_info.is_valid())) {
    ret = OB_ERR_UNEXPECTED;
    DETECT_LOG_(WARN, "execute collect callback success, but user_report_info invalid", K(*this));
  } else {
    CLICK();
    LockGuard guard(lock_);
    if (CLICK() && 
       OB_FAIL(inner_report_info.set_args(self_key_,
                                          private_label_.get_id(), ObClockGenerator::getRealClock(),
                                          created_time_, event_id,
                                          cycle_info.get_collected_info().empty() ?
                                          ROLE::VICTIM : ROLE::WITNESS,
                                          allow_detect_time_ - created_time_,
                                          private_label_.get_priority(),
                                          user_report_info))) {
      DETECT_LOG_(WARN, "construct inner report info failed", K(*this), K(cycle_info));
    } else if (CLICK() && OB_FAIL(cycle_info.append(inner_report_info))) {
      DETECT_LOG_(WARN, "append report to cycle info failed", K(*this), K(cycle_info));
    }
  }
  return ret;
}

int ObLCLNode::broadcast_cycle_info_(ObDeadLockCycleInfo &cycle_info)
{
  int ret = OB_SUCCESS;
  BlockList block_list_copy;

  DETECT_TIME_GUARD(100_ms);
  {
    int64_t unused_level;
    ObLCLLabel unused_label;
    LockGuard guard(lock_);
    if (OB_FAIL(get_state_snapshot_(block_list_copy, unused_level, unused_label))) {
      return ret == OB_CANCELED ? OB_SUCCESS : ret;
    }
  }
  CLICK();
  for (int64_t idx = 0; idx < block_list_copy.count() && OB_SUCC(ret) && !is_retired_(); ++idx) {
    cycle_info.set_dest_key(block_list_copy.at(idx).get_user_key());
    if (CLICK() &&
        OB_FAIL(::oceanbase::share::server_service<::oceanbase::share::detector::ObDeadLockDetectorMgr>()->post_cycle_info_(cycle_info))) {
      DETECT_LOG_(WARN, "enqueue deadlock cycle info failed", KR(ret), K(cycle_info));
    }
  }
  return ret;
}

int ObLCLNode::push_state_to_downstreams_with_lock_(int64_t send_ts, int32_t phase_width_us)
{
  int ret = OB_SUCCESS;
  int64_t lclv_snapshot = INVALID_VALUE;
  ObLCLLabel public_label_snapshot;
  BlockList blocklist_snapshot;

  DETECT_TIME_GUARD(100_ms);
  {
    LockGuard guard(lock_);
    CLICK();
    if (OB_FAIL(get_state_snapshot_(blocklist_snapshot, lclv_snapshot, public_label_snapshot))) {
      return ret == OB_CANCELED ? OB_SUCCESS : ret;
    }
  }

  CLICK();
  if (ATOMIC_LOAD(&count_down_allow_detect_) != 0) {
    DETECT_LOG_(INFO, "not allow do detect cause count_down_allow_detect_ is not dec to 0 yet",
                      K(blocklist_snapshot), K(lclv_snapshot), K(public_label_snapshot),
                      K(*this));
  } else if (OB_FAIL(broadcast_(blocklist_snapshot, lclv_snapshot, public_label_snapshot,
                                send_ts, phase_width_us))) {
    DETECT_LOG_(WARN, "boardcast failed",
                      K(blocklist_snapshot), K(lclv_snapshot), K(public_label_snapshot),
                      K(*this));
  } else if (!reported_waiting_) {
    LockGuard guard(lock_);
    reported_waiting_ = true;
    if (blocklist_snapshot.empty()) {
      DETECT_LOG_(WARN, "not waiting", K(*this), K_(period_start_ts));
    } else {
      DETECT_LOG_(INFO, "waiting for", K_(self_key), K(blocklist_snapshot), KPC(this));
    }

    if (!parent_list_.empty()) {
      for (int64_t idx = 0; idx < parent_list_.count() && !is_retired_(); ++idx) {
        if (OB_FAIL(::oceanbase::share::server_service<::oceanbase::share::detector::ObDeadLockDetectorMgr>()->post_parent_notification_(
                parent_list_.at(idx).get_user_key(), self_key_))) {
          DETECT_LOG_(WARN, "enqueue parent notification failed",
                      KR(ret), K(parent_list_.at(idx)), K(*this));
        }
      }
    }
  }

  return ret;
}

void ObLCLNode::unregister_self_()
{
  int ret = share::server_service<ObDeadLockDetectorMgr>()->unregister_key_(self_key_, this);
  if (ret != OB_SUCCESS && ret != OB_ENTRY_NOT_EXIST) {
    DETECT_LOG_(WARN, "unregister detector failed", KR(ret), K(*this));
  }
}

void ObLCLNode::prune_inactive_children_()
{
  int ret = OB_SUCCESS;
  ObSEArray<ObDependencyResource, 1> children;
  if (OB_FAIL(get_block_list(children))) {
    return;
  }
  for (int64_t i = children.count() - 1; i >= 0; --i) {
    const ObDependencyResource &child = children.at(i);
    bool has_parent = false;
    if (OB_FAIL(share::server_service<ObDeadLockDetectorMgr>()->child_has_parent_(
          child.get_user_key(), self_key_, has_parent))) {
      DETECT_LOG_(WARN, "check child detector failed", KR(ret), K(child), K_(self_key));
    } else if (!has_parent) {
      LockGuard guard(lock_);
      // Foreground operations may have replaced the list while we checked the child.
      if (i < block_list_.count() && block_list_.at(i) == child && OB_FAIL(block_list_.remove(i))) {
        DETECT_LOG_(WARN, "remove inactive child failed", KR(ret), K(child), K_(self_key));
      }
    }
  }
}

bool ObLCLNode::refresh_lcl_period_(int64_t now, int32_t phase_width_us)
{
  int ret = OB_SUCCESS;
  DETECT_TIME_GUARD(10_ms);
  const bool check_children = is_synthetic_parent_ && now >= next_child_check_ts_;
  if (check_children && !is_retired_()) {
    next_child_check_ts_ = now + PARENT_CHILD_CHECK_INTERVAL;
    prune_inactive_children_();
  }
  {
    LockGuard guard(lock_);
    if (is_retired_()) {
      return false;
    }
    const uint64_t current_us = static_cast<uint64_t>(now);
    if ((!is_synthetic_parent_ && timeout_ts_ == 0 && now - created_time_ > static_cast<int64_t>(1_hour))
        || (timeout_ts_ > 0 && current_us > timeout_ts_ && current_us - timeout_ts_ > 10_min)) {
      if (REACH_TIME_INTERVAL(1_min)) {
        DETECT_LOG_(WARN, "long lived lcl node, maybe leaked", K(*this));
      }
    }
    if ((timeout_ts_ == 0 || current_us <= timeout_ts_) && (!check_children || !block_list_.empty())) {
      const int64_t period_us = 2LL * phase_width_us;
      const int64_t period_start = now - now % period_us;
      if (period_start != period_start_ts_ || phase_width_us != phase_width_us_) {
        period_start_ts_ = period_start;
        phase_width_us_ = phase_width_us;
        public_label_ = private_label_;
        reported_waiting_ = false;
        sent_cycle_info_ = false;
      }
      return true;
    }
    // Serialize expiration with timeout extensions. The caller holds a map reference.
    retire();
  }
  unregister_self_();
  return false;
}

int64_t ObLCLNode::scan_if_due(int64_t now)
{
  int ret = OB_SUCCESS;
  if (is_retired_()) {
    return INT64_MAX;
  }
  if (now < next_scan_ts_) {
    return next_scan_ts_;
  }

  DETECT_TIME_GUARD(100_ms);
  const int64_t current_ts = ObClockGenerator::getRealClock();
  if (current_ts < next_scan_ts_) {
    return next_scan_ts_;
  }
  if (current_ts - next_scan_ts_ > static_cast<int64_t>(100_ms) && REACH_TIME_INTERVAL(100_ms)) {
    DETECT_LOG_(WARN, "detector scan delayed", K(current_ts), K_(next_scan_ts), K(*this));
  }

  const int64_t interval = config::_lcl_op_interval();
  if (interval == 0) {
    retire();
    unregister_self_();
    return INT64_MAX;
  }
  const int32_t phase_width = lcl_phase_width_us(interval);
  if (!refresh_lcl_period_(current_ts, phase_width)) {
    return INT64_MAX;
  }
  if (OB_FAIL(push_state_to_downstreams_with_lock_(current_ts, phase_width))) {
    DETECT_LOG_(WARN, "push state to downstreams failed", KR(ret), K(*this));
  }
  if (is_retired_()) {
    return INT64_MAX;
  }
  next_scan_ts_ = next_scan_time(current_ts, allow_detect_time_, interval);
  return next_scan_ts_;
}

}
}
}
