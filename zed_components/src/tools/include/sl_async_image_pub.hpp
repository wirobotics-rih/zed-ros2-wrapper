// Copyright 2026 WIRobotics
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef SL_ASYNC_IMAGE_PUB_HPP_
#define SL_ASYNC_IMAGE_PUB_HPP_

#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include <image_transport/image_transport.hpp>
#include <sensor_msgs/msg/image.hpp>

namespace sl_tools
{

/**
 * @brief Runs the image_transport compression plugins (compressed, ffmpeg,
 *        compressedDepth, ...) of each topic in a thread of that topic.
 *
 * image_transport::Publisher::publish() encodes inside the call. Called from
 * the video thread, one topic after the other, the encodes add up and the
 * time they take is taken from every topic of the camera, the raw ones
 * included. Here the video thread only hands the image over:
 *  - one thread per topic, so two topics encode at the same time;
 *  - never blocks: an image the thread has not started on is replaced by the
 *    newer one (the encoder is slower than the camera -> lower rate on that
 *    topic alone, always the latest image, no queue building up).
 */
class AsyncImagePub
{
public:
  AsyncImagePub() = default;
  AsyncImagePub(const AsyncImagePub &) = delete;
  AsyncImagePub & operator=(const AsyncImagePub &) = delete;
  ~AsyncImagePub() {stop();}

  void publish(
    const image_transport::Publisher & pub,
    std::unique_ptr<sensor_msgs::msg::Image> msg)
  {
    Worker * w = nullptr;
    {
      std::lock_guard<std::mutex> lock(mMutex);
      if (mStopped) {
        return;
      }
      auto & slot = mWorkers[pub.getTopic()];
      if (!slot) {
        slot = std::make_unique<Worker>();
        slot->pub = pub;
        slot->th = std::thread(&AsyncImagePub::run, slot.get());
      }
      w = slot.get();
    }
    {
      std::lock_guard<std::mutex> lock(w->m);
      w->next = std::move(msg);
    }
    w->cv.notify_one();
  }

  // Ends the threads (each finishes the image it is encoding). Publishing
  // after this does nothing: call it before the publishers are destroyed.
  void stop()
  {
    std::map<std::string, std::unique_ptr<Worker>> workers;
    {
      std::lock_guard<std::mutex> lock(mMutex);
      mStopped = true;
      workers.swap(mWorkers);
    }
    for (auto & it : workers) {
      {
        std::lock_guard<std::mutex> lock(it.second->m);
        it.second->run = false;
      }
      it.second->cv.notify_one();
      if (it.second->th.joinable()) {
        it.second->th.join();
      }
    }
  }

private:
  struct Worker
  {
    image_transport::Publisher pub;
    std::mutex m;
    std::condition_variable cv;
    std::unique_ptr<sensor_msgs::msg::Image> next;
    bool run = true;
    std::thread th;
  };

  static void run(Worker * w)
  {
    for (;; ) {
      std::unique_ptr<sensor_msgs::msg::Image> msg;
      {
        std::unique_lock<std::mutex> lock(w->m);
        w->cv.wait(lock, [w] {return w->next || !w->run;});
        if (!w->run) {
          return;
        }
        msg = std::move(w->next);
      }
      try {
        w->pub.publish(std::move(msg));
      } catch (...) {
        // same as the synchronous path: a failed publish drops the image
      }
    }
  }

  std::mutex mMutex;
  bool mStopped = false;
  std::map<std::string, std::unique_ptr<Worker>> mWorkers;
};

}  // namespace sl_tools

#endif  // SL_ASYNC_IMAGE_PUB_HPP_
